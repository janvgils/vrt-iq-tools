//
// Copyright 2026 by the vrt-iq-tools contributors
//
// SPDX-License-Identifier: MIT
//

// Nuand bladeRF (x40, x115, 2.0 micro) RX samples to VRT.
//
// Samples are read with the synchronous libbladeRF API, in the metadata format
// so that every read carries the FPGA timestamp of its first sample. A jump in
// that timestamp is the number of samples that were lost, which keeps packet
// timestamps on the sample clock across an overrun (see vrt-rx-queue.h).

#include <libbladeRF.h>

#include <boost/algorithm/string.hpp>
#include <boost/format.hpp>
#include <boost/program_options.hpp>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <csignal>
#include <cstdio>
#include <cstring>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

#include <zmq.h>

// VRT
#include <vrt/vrt_init.h>
#include <vrt/vrt_read.h>
#include <vrt/vrt_string.h>
#include <vrt/vrt_types.h>
#include <vrt/vrt_util.h>
#include <vrt/vrt_write.h>

// VRT tools functions
#include "vrt-rx-queue.h"
#include "vrt-tools.h"

namespace po = boost::program_options;

// Synchronous stream parameters. A buffer is a multiple of 2048 samples; with
// two channels the counts are in samples over both channels.
static const unsigned SYNC_NUM_BUFFERS    = 64;
static const unsigned SYNC_NUM_TRANSFERS  = 16;
static const unsigned SYNC_BUFFER_SAMPLES = 16384;
static const unsigned SYNC_STREAM_TIMEOUT = 3500;  // ms, underlying USB stream
static const unsigned READ_TIMEOUT_MS     = 500;   // ms, one bladerf_sync_rx()
static const unsigned STALL_TIMEOUT_MS    = 5000;  // no samples at all for this long: give up

// Seconds of samples that the queue between the reader and the main loop holds.
static const double QUEUE_SECONDS = 0.25;

static std::atomic<bool> stop_signal_called{false};
static void sig_int_handler(int)
{
    stop_signal_called = true;
}

// Same output as vrt_rx_print_progress() in vrt-rx-queue.h, but with the
// full-scale value of the samples as a parameter: with --raw they are 12-bit.
static void print_progress(double rate, unsigned channel, const int16_t *iq, size_t num_samps, double datatype_max)
{
    double max_iq    = 0;
    uint32_t clip_iq = 0;

    for (size_t i = 0; i < num_samps; i++) {
        const double sample_i = std::fabs((double)iq[2 * i]);
        const double sample_q = std::fabs((double)iq[2 * i + 1]);
        max_iq                = std::fmax(max_iq, std::fmax(sample_i, sample_q));
        if (sample_i > datatype_max * 0.99 || sample_q > datatype_max * 0.99)
            clip_iq++;
    }

    printf("\t%.6f Msps, CH%u: %3.0f dBFS (%2.0f/%d bits), %2.0f%% clip. \n", rate / 1e6, channel,
           20 * std::log10(max_iq / datatype_max), std::ceil(std::log2(max_iq) + 1),
           (int)std::ceil(std::log2(datatype_max) + 1), 100.0 * clip_iq / num_samps);
    fflush(stdout);
}

static bool check(int status, const char *what)
{
    if (status != 0) {
        fprintf(stderr, "%s failed: %s (%d)\n", what, bladerf_strerror(status), status);
        return false;
    }
    return true;
}

static double range_min(const struct bladerf_range *r)
{
    return (double)r->min * (r->scale != 0 ? r->scale : 1.0);
}

static double range_max(const struct bladerf_range *r)
{
    return (double)r->max * (r->scale != 0 ? r->scale : 1.0);
}

static bool parse_list(const std::string &text, std::vector<double> *out)
{
    std::vector<std::string> parts;
    boost::split(parts, text, boost::is_any_of(","));
    out->clear();
    for (auto &part : parts) {
        boost::trim(part);
        try {
            size_t used = 0;
            out->push_back(std::stod(part, &used));
            if (used != part.size())
                return false;
        } catch (...) {
            return false;
        }
    }
    return not out->empty();
}

static void list_devices()
{
    struct bladerf_devinfo *list = nullptr;
    const int n                  = bladerf_get_device_list(&list);

    if (n == BLADERF_ERR_NODEV or n == 0) {
        printf("No bladeRF devices found.\n");
        return;
    }
    if (n < 0) {
        fprintf(stderr, "bladerf_get_device_list() failed: %s (%d)\n", bladerf_strerror(n), n);
        return;
    }

    for (int i = 0; i < n; i++) {
        printf("%d: serial %s, %s, USB bus %u address %u, backend %s, instance %u\n", i, list[i].serial,
               list[i].product, list[i].usb_bus, list[i].usb_addr, bladerf_backend_str(list[i].backend),
               list[i].instance);
    }
    bladerf_free_device_list(list);
}

// Configure the gain of one channel. Manual gain is set explicitly: the
// bladeRF 2.0 powers up in AGC, where a gain setting would be overridden.
static bool configure_gain(struct bladerf *dev, bladerf_channel ch, bool agc, double gain_db, double *actual)
{
    int status;

    if (agc) {
        status = bladerf_set_gain_mode(dev, ch, BLADERF_GAIN_DEFAULT);
        if (not check(status, "bladerf_set_gain_mode(AGC)"))
            return false;
    } else {
        status = bladerf_set_gain_mode(dev, ch, BLADERF_GAIN_MGC);
        // Older bladeRF 1 FPGAs have manual gain only.
        if (status != 0 and status != BLADERF_ERR_UNSUPPORTED and not check(status, "bladerf_set_gain_mode(MGC)"))
            return false;

        const struct bladerf_range *range = nullptr;
        if (bladerf_get_gain_range(dev, ch, &range) == 0 and range != nullptr) {
            const double clamped = std::min(std::max(gain_db, range_min(range)), range_max(range));
            if (clamped != gain_db)
                fprintf(stderr, "Warning: gain %.1f dB is outside the range %.0f to %.0f dB, using %.1f dB.\n", gain_db,
                        range_min(range), range_max(range), clamped);
            gain_db = clamped;
        }
        if (not check(bladerf_set_gain(dev, ch, (bladerf_gain)std::lround(gain_db)), "bladerf_set_gain"))
            return false;
    }

    bladerf_gain g = 0;
    if (bladerf_get_gain(dev, ch, &g) == 0)
        *actual = (double)g;
    else
        *actual = gain_db;

    // Check what the device did with the request. A manual gain that is not
    // in force would otherwise go unnoticed: the AGC of the bladeRF 2.0
    // settles on the maximum gain when the band is quiet.
    if (not agc) {
        bladerf_gain_mode mode = BLADERF_GAIN_MGC;
        if (bladerf_get_gain_mode(dev, ch, &mode) == 0 and mode != BLADERF_GAIN_MGC)
            fprintf(stderr, "Warning: manual gain was requested, but the bladeRF reports an automatic gain mode.\n");
        if (std::fabs(*actual - gain_db) > 1.0)
            fprintf(stderr, "Warning: gain %.0f dB was requested, the bladeRF reports %.0f dB.\n", gain_db, *actual);
    }
    return true;
}

// State shared by the reader thread and the main loop.
struct bladerf_reader {
    struct bladerf *dev = nullptr;
    std::vector<vrt_rx_queue *> queues;  // one per VRT stream
    std::vector<unsigned> position;      // per stream: channel position in the hardware sample layout
    unsigned layout_channels = 1;        // 1 (x1) or 2 (x2)
    unsigned read_samples    = SYNC_BUFFER_SAMPLES;
    bool scale_to_16bit      = true;

    std::atomic<bool> stop{false};
    std::atomic<bool> failed{false};
    std::atomic<uint64_t> overruns{0};       // reads that reported an overrun
    std::atomic<uint64_t> gap_events{0};     // timestamp jumps
    std::atomic<uint64_t> frames_read{0};    // frames (samples per channel) received
    std::atomic<uint64_t> frames_missed{0};  // frames lost, from the timestamp jumps
};

static void reader_thread(bladerf_reader *r)
{
    const unsigned nch   = r->layout_channels;
    const size_t frames  = r->read_samples / nch;
    const size_t streams = r->queues.size();

    std::vector<int16_t> raw(2 * (size_t)r->read_samples);
    std::vector<std::vector<int16_t>> chan(streams, std::vector<int16_t>(2 * frames));

    struct bladerf_metadata meta;
    bool have_expected   = false;
    uint64_t expected_ts = 0;
    unsigned stalled_ms  = 0;
    bool warned_backward = false;

    while (not r->stop.load()) {
        memset(&meta, 0, sizeof(meta));
        meta.flags = BLADERF_META_FLAG_RX_NOW;

        const int status                 = bladerf_sync_rx(r->dev, raw.data(), r->read_samples, &meta, READ_TIMEOUT_MS);
        const struct vrt_time_ps arrival = vrt_time_now();

        if (status == BLADERF_ERR_TIMEOUT) {
            stalled_ms += READ_TIMEOUT_MS;
            if (stalled_ms >= STALL_TIMEOUT_MS) {
                fprintf(stderr, "Error: no samples from the bladeRF for %u s.\n", stalled_ms / 1000);
                r->failed = true;
                break;
            }
            continue;
        }
        stalled_ms = 0;

        if (status != 0) {
            fprintf(stderr, "Error: bladerf_sync_rx() failed: %s (%d)\n", bladerf_strerror(status), status);
            r->failed = true;
            break;
        }

        if (meta.status & BLADERF_META_STATUS_OVERRUN)
            r->overruns++;

        // On an overrun fewer samples than requested are valid.
        const size_t got = meta.actual_count / nch;
        if (got == 0)
            continue;

        // The timestamp counts frames. Anything between where the previous
        // read ended and where this one starts was lost.
        uint64_t dropped = 0;
        if (have_expected) {
            if (meta.timestamp > expected_ts) {
                dropped = meta.timestamp - expected_ts;
                r->gap_events++;
                r->frames_missed += dropped;
            } else if (meta.timestamp < expected_ts and not warned_backward) {
                fprintf(stderr, "Warning: bladeRF timestamp went backwards (%llu, expected %llu).\n",
                        (unsigned long long)meta.timestamp, (unsigned long long)expected_ts);
                warned_backward = true;
            }
        }
        have_expected = true;
        expected_ts   = meta.timestamp + got;
        r->frames_read += got;

        // Deinterleave the channels, and bring the 12-bit Q11 samples to the
        // 16-bit full scale that the VRT clients expect.
        const size_t stride = 2 * (size_t)nch;
        for (size_t s = 0; s < streams; s++) {
            const int16_t *in = raw.data() + 2 * (size_t)r->position[s];
            int16_t *out      = chan[s].data();
            if (r->scale_to_16bit) {
                for (size_t f = 0; f < got; f++) {
                    const int i    = std::min(2047, std::max(-2048, (int)in[f * stride]));
                    const int q    = std::min(2047, std::max(-2048, (int)in[f * stride + 1]));
                    out[2 * f]     = (int16_t)(i * 16);
                    out[2 * f + 1] = (int16_t)(q * 16);
                }
            } else {
                for (size_t f = 0; f < got; f++) {
                    out[2 * f]     = in[f * stride];
                    out[2 * f + 1] = in[f * stride + 1];
                }
            }
            vrt_rx_push(r->queues[s], arrival, chan[s].data(), got, dropped);
        }
    }
}

int main(int argc, char *argv[])
{
    // variables to be set by po
    std::string merge_address, device_given, serial_given, channel_list, gain_list, clock_sel, tamer_mode, log_level;
    uint64_t total_num_samps = 0;
    uint16_t instance, port, merge_port;
    int hwm;
    int rt_priority = 0;
    double rate, freq, bw, total_time, setup_time, refin_freq;
    bool merge;

    // setup the program options
    po::options_description desc("Allowed options");
    // clang-format off
    desc.add_options()
        ("help", "help message")
        ("list", "list the attached bladeRF devices and exit")
        ("device", po::value<std::string>(&device_given), "libbladeRF device identifier, e.g. \"libusb:serial=abc\" or \"*:instance=1\"")
        ("serial", po::value<std::string>(&serial_given), "serial number (or the start of it) of the bladeRF to use")
        ("rate", po::value<double>(&rate)->default_value(2e6), "rate of incoming samples")
        ("freq", po::value<double>(&freq)->default_value(100e6), "RF center frequency in Hz (the default is raised to the lowest frequency of the device if that is higher)")
        ("bw", po::value<double>(&bw), "analog filter bandwidth in Hz (default 0.8 x rate)")
        ("gain", po::value<std::string>(&gain_list)->default_value("30"), "manual gain in dB; one value, or one per channel (\"30,25\")")
        ("agc", "automatic gain control instead of a manual gain")
        ("channels", po::value<std::string>(&channel_list)->default_value("0"), "which RX channel(s) to use: \"0\", \"1\" or \"0,1\" (bladeRF 2.0 only)")
        ("zmq-split", "create a ZeroMQ stream per VRT channel, increasing port number for additional streams")
        ("raw", "keep the native 12-bit samples instead of shifting them to 16-bit full scale")
        ("bias-tee", "enable bias tee power on the RX port (bladeRF 2.0)")
        ("xb200", "attach the XB-200 transverter board (bladeRF 1)")
        ("clock-sel", po::value<std::string>(&clock_sel), "clock source: onboard or external (bladeRF 2.0)")
        ("clock-out", "enable the clock output (bladeRF 2.0)")
        ("refin-freq", po::value<double>(&refin_freq), "discipline the VCTCXO to a reference clock input of this frequency in Hz (bladeRF 2.0)")
        ("vctcxo-tamer", po::value<std::string>(&tamer_mode), "tame the VCTCXO with an input: off, 1pps or 10mhz (bladeRF 1)")
        ("temp", "read the temperature sensor (bladeRF 2.0)")
        ("nsamps", po::value<uint64_t>(&total_num_samps)->default_value(0), "total number of samples to receive")
        ("duration", po::value<double>(&total_time)->default_value(0), "total number of seconds to receive")
        ("setup", po::value<double>(&setup_time)->default_value(1.0), "seconds of setup time")
        ("progress", "periodically display short-term bandwidth")
        ("stats", "show average bandwidth on exit")
        ("priority", po::value<int>(&rt_priority)->implicit_value(50), "realtime (SCHED_RR) scheduling, optionally with priority 1-99 (default 50)")
        ("int-second", "align start of reception to integer second")
        ("log-level", po::value<std::string>(&log_level), "libbladeRF log level: verbose, debug, info, warning, error, critical or silent")
        ("instance", po::value<uint16_t>(&instance)->default_value(0), "VRT ZMQ instance")
        ("port", po::value<uint16_t>(&port), "VRT ZMQ port")
        ("merge", po::value<bool>(&merge)->default_value(true), "Merge another VRT ZMQ stream (SUB connect)")
        ("merge-port", po::value<uint16_t>(&merge_port)->default_value(50011), "VRT ZMQ merge port")
        ("merge-address", po::value<std::string>(&merge_address)->default_value("localhost"), "VRT ZMQ merge address")
        ("hwm", po::value<int>(&hwm)->default_value(10000), "VRT ZMQ HWM")
    ;
    // clang-format on
    po::variables_map vm;
    try {
        po::store(po::parse_command_line(argc, argv, desc), vm);
        po::notify(vm);
    } catch (const std::exception &e) {
        fprintf(stderr, "Error: %s\n", e.what());
        return EXIT_FAILURE;
    }

    // print the help message
    if (vm.count("help")) {
        std::cout << boost::format("bladeRF RX samples to VRT. %s") % desc << std::endl;
        std::cout << std::endl
                  << "This application streams data from one or two RX channels of a Nuand bladeRF \n"
                     "to VRT. Use --instance to give each bladeRF in use its own ports.\n"
                  << std::endl;
        return EXIT_SUCCESS;
    }

    if (vm.count("log-level")) {
        static const struct {
            const char *name;
            bladerf_log_level level;
        } levels[] = {{"verbose", BLADERF_LOG_LEVEL_VERBOSE}, {"debug", BLADERF_LOG_LEVEL_DEBUG},
                      {"info", BLADERF_LOG_LEVEL_INFO},       {"warning", BLADERF_LOG_LEVEL_WARNING},
                      {"error", BLADERF_LOG_LEVEL_ERROR},     {"critical", BLADERF_LOG_LEVEL_CRITICAL},
                      {"silent", BLADERF_LOG_LEVEL_SILENT}};
        bool found = false;
        for (const auto &l : levels) {
            if (boost::iequals(log_level, l.name)) {
                bladerf_log_set_verbosity(l.level);
                found = true;
            }
        }
        if (not found) {
            fprintf(stderr, "argument error: unknown log level '%s'\n", log_level.c_str());
            return EXIT_FAILURE;
        }
    }

    if (vm.count("list")) {
        list_devices();
        return EXIT_SUCCESS;
    }

    const bool bw_summary  = vm.count("progress") > 0;
    const bool stats       = vm.count("stats") > 0;
    const bool agc         = vm.count("agc") > 0;
    const bool split       = vm.count("zmq-split") > 0;
    const bool bias_tee    = vm.count("bias-tee") > 0;
    const bool enable_temp = vm.count("temp") > 0;
    const bool int_second  = vm.count("int-second") > 0;

    if (vm.count("priority") and (rt_priority < 1 or rt_priority > 99)) {
        fprintf(stderr, "argument error: priority must be between 1 and 99\n");
        return EXIT_FAILURE;
    }
    if (vm.count("device") and vm.count("serial")) {
        fprintf(stderr, "argument error: --device and --serial cannot be combined\n");
        return EXIT_FAILURE;
    }
    if (vm.count("clock-sel") and not boost::iequals(clock_sel, "onboard") and
        not boost::iequals(clock_sel, "external")) {
        fprintf(stderr, "argument error: --clock-sel must be onboard or external\n");
        return EXIT_FAILURE;
    }
    bladerf_vctcxo_tamer_mode tamer = BLADERF_VCTCXO_TAMER_DISABLED;
    if (vm.count("vctcxo-tamer")) {
        if (boost::iequals(tamer_mode, "off"))
            tamer = BLADERF_VCTCXO_TAMER_DISABLED;
        else if (boost::iequals(tamer_mode, "1pps"))
            tamer = BLADERF_VCTCXO_TAMER_1_PPS;
        else if (boost::iequals(tamer_mode, "10mhz"))
            tamer = BLADERF_VCTCXO_TAMER_10_MHZ;
        else {
            fprintf(stderr, "argument error: --vctcxo-tamer must be off, 1pps or 10mhz\n");
            return EXIT_FAILURE;
        }
    }

    // Channels: the position in the list is the VRT stream, the value the hardware channel.
    std::vector<double> channel_values;
    std::vector<int> hw;
    if (not parse_list(channel_list, &channel_values)) {
        fprintf(stderr, "argument error: cannot parse --channels '%s'\n", channel_list.c_str());
        return EXIT_FAILURE;
    }
    for (double c : channel_values) {
        if (c != 0 and c != 1) {
            fprintf(stderr, "argument error: --channels takes 0 and/or 1\n");
            return EXIT_FAILURE;
        }
        hw.push_back((int)c);
    }
    if (hw.size() > 2 or (hw.size() == 2 and hw[0] == hw[1])) {
        fprintf(stderr, "argument error: --channels must be one channel, or 0 and 1 together\n");
        return EXIT_FAILURE;
    }
    const size_t nstreams = hw.size();

    std::vector<double> gains;
    if (not parse_list(gain_list, &gains) or (gains.size() != 1 and gains.size() != nstreams)) {
        fprintf(stderr, "argument error: --gain takes one value, or one per channel\n");
        return EXIT_FAILURE;
    }
    while (gains.size() < nstreams)
        gains.push_back(gains[0]);

    if (rate <= 0) {
        fprintf(stderr, "argument error: rate must be positive\n");
        return EXIT_FAILURE;
    }
    if (std::floor(rate) != rate)
        fprintf(stderr, "Warning: rate %.3f Hz is not an integer, rounding to %.0f Hz.\n", rate, std::round(rate));
    rate = std::round(rate);

    // ---- Open the device ------------------------------------------------

    struct bladerf *dev = nullptr;
    int status;

    if (vm.count("serial")) {
        struct bladerf_devinfo *list = nullptr;
        const int n                  = bladerf_get_device_list(&list);
        if (n == BLADERF_ERR_NODEV or n == 0) {
            fprintf(stderr, "Error: no bladeRF devices found.\n");
            return EXIT_FAILURE;
        }
        if (n < 0) {
            fprintf(stderr, "bladerf_get_device_list() failed: %s (%d)\n", bladerf_strerror(n), n);
            return EXIT_FAILURE;
        }

        std::vector<int> matches;
        for (int i = 0; i < n; i++)
            if (boost::istarts_with(std::string(list[i].serial), serial_given))
                matches.push_back(i);

        if (matches.size() != 1) {
            if (matches.empty())
                fprintf(stderr, "Error: no bladeRF with a serial number starting with '%s'.\n", serial_given.c_str());
            else
                fprintf(stderr, "Error: '%s' matches %zu bladeRF devices, give more of the serial number:\n",
                        serial_given.c_str(), matches.size());
            for (int i : (matches.empty() ? std::vector<int>() : matches))
                fprintf(stderr, "  %s\n", list[i].serial);
            bladerf_free_device_list(list);
            return EXIT_FAILURE;
        }

        status = bladerf_open_with_devinfo(&dev, &list[matches[0]]);
        bladerf_free_device_list(list);
    } else {
        if (not vm.count("device")) {
            struct bladerf_devinfo *list = nullptr;
            const int n                  = bladerf_get_device_list(&list);
            if (n > 1)
                fprintf(stderr, "Note: %d bladeRF devices found, using the first. Use --serial to choose one.\n", n);
            if (n > 0)
                bladerf_free_device_list(list);
        }
        status = bladerf_open(&dev, vm.count("device") ? device_given.c_str() : nullptr);
    }
    if (not check(status, "bladerf_open()"))
        return EXIT_FAILURE;

    const std::string board = bladerf_get_board_name(dev);
    const bool is_bladerf2  = (board == "bladerf2");

    struct bladerf_serial serial_struct;
    memset(&serial_struct, 0, sizeof(serial_struct));
    bladerf_get_serial_struct(dev, &serial_struct);

    struct bladerf_version version;
    fprintf(stderr, "Board: %s, serial %s\n", board.c_str(), serial_struct.serial);
    if (bladerf_fw_version(dev, &version) == 0)
        fprintf(stderr, "Firmware version: %s\n", version.describe);

    if (bladerf_is_fpga_configured(dev) != 1) {
        fprintf(stderr, "Error: the FPGA of the bladeRF is not loaded. Load it with: bladeRF-cli -l <fpga.rbf>\n");
        bladerf_close(dev);
        return EXIT_FAILURE;
    }
    if (bladerf_fpga_version(dev, &version) == 0)
        fprintf(stderr, "FPGA version: %s\n", version.describe);

    const size_t rx_channels = bladerf_get_channel_count(dev, BLADERF_RX);
    for (int c : hw) {
        if ((size_t)c >= rx_channels) {
            fprintf(stderr, "Error: this bladeRF has %zu RX channel(s), channel %d does not exist.\n", rx_channels, c);
            bladerf_close(dev);
            return EXIT_FAILURE;
        }
    }

    const bladerf_dev_speed speed = bladerf_device_speed(dev);
    fprintf(stderr, "USB speed: %s\n",
            speed == BLADERF_DEVICE_SPEED_SUPER  ? "SuperSpeed (USB 3)"
            : speed == BLADERF_DEVICE_SPEED_HIGH ? "HighSpeed (USB 2)"
                                                 : "unknown");
    if (speed == BLADERF_DEVICE_SPEED_HIGH and rate * (double)nstreams > 7.5e6)
        fprintf(stderr, "Warning: a USB 2 connection carries roughly 7 Msps; expect lost samples at %.2f Msps.\n",
                rate * (double)nstreams / 1e6);

    std::signal(SIGINT, &sig_int_handler);
    std::signal(SIGTERM, &sig_int_handler);

    // Everything from here on goes through this, so that the device is always released.
    auto fail = [&](const char *message) {
        if (message != nullptr)
            fprintf(stderr, "%s\n", message);
        bladerf_close(dev);
        return EXIT_FAILURE;
    };

    const bladerf_channel ch0 = BLADERF_CHANNEL_RX(hw[0]);

    // ---- Hardware options -----------------------------------------------

    if (vm.count("xb200")) {
        if (not check(bladerf_expansion_attach(dev, BLADERF_XB_200), "bladerf_expansion_attach(XB-200)"))
            return fail(nullptr);
    }

    if (vm.count("clock-sel")) {
        const bladerf_clock_select sel =
            boost::iequals(clock_sel, "external") ? CLOCK_SELECT_EXTERNAL : CLOCK_SELECT_ONBOARD;
        if (not check(bladerf_set_clock_select(dev, sel), "bladerf_set_clock_select()"))
            return fail(nullptr);
        fprintf(stderr, "Clock source: %s\n", boost::iequals(clock_sel, "external") ? "external" : "onboard");
    }
    if (vm.count("clock-out")) {
        if (not check(bladerf_set_clock_output(dev, true), "bladerf_set_clock_output()"))
            return fail(nullptr);
    }
    if (vm.count("refin-freq")) {
        if (not check(bladerf_set_pll_refclk(dev, (uint64_t)refin_freq), "bladerf_set_pll_refclk()"))
            return fail(nullptr);
        if (not check(bladerf_set_pll_enable(dev, true), "bladerf_set_pll_enable()"))
            return fail(nullptr);
        // Let the PLL settle, as bladeRF-cli does.
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
        fprintf(stderr, "VCTCXO disciplined to a %.0f Hz reference\n", refin_freq);
    }
    if (vm.count("vctcxo-tamer")) {
        if (not check(bladerf_set_vctcxo_tamer_mode(dev, tamer), "bladerf_set_vctcxo_tamer_mode()"))
            return fail(nullptr);
    }

    if (bias_tee) {
        for (int c : hw)
            if (not check(bladerf_set_bias_tee(dev, BLADERF_CHANNEL_RX(c), true), "bladerf_set_bias_tee()"))
                return fail(nullptr);
    }

    // ---- Sample rate, bandwidth, frequency, gain ---------------------------

    const struct bladerf_range *range = nullptr;

    if (bladerf_get_sample_rate_range(dev, ch0, &range) == 0 and range != nullptr) {
        if (rate < range_min(range) or rate > range_max(range)) {
            fprintf(stderr, "argument error: rate must be between %.0f and %.0f Hz for this bladeRF.\n",
                    range_min(range), range_max(range));
            return fail(nullptr);
        }
    }
    bladerf_sample_rate actual_rate_u = 0;
    if (not check(bladerf_set_sample_rate(dev, ch0, (bladerf_sample_rate)rate, &actual_rate_u),
                  "bladerf_set_sample_rate()"))
        return fail(nullptr);

    // The exact rate can be fractional.
    double actual_rate = (double)actual_rate_u;
    {
        struct bladerf_rational_rate rr;
        if (bladerf_get_rational_sample_rate(dev, ch0, &rr) == 0 and rr.den != 0)
            actual_rate = (double)rr.integer + (double)rr.num / (double)rr.den;
    }
    fprintf(stderr, "Sample rate: %.6f MS/s\n", actual_rate / 1e6);

    std::vector<double> actual_bw(nstreams, 0.0);
    for (size_t i = 0; i < nstreams; i++) {
        const bladerf_channel ch = BLADERF_CHANNEL_RX(hw[i]);
        double want              = vm.count("bw") ? bw : 0.8 * actual_rate;
        if (bladerf_get_bandwidth_range(dev, ch, &range) == 0 and range != nullptr)
            want = std::min(std::max(want, range_min(range)), range_max(range));
        bladerf_bandwidth got = 0;
        if (not check(bladerf_set_bandwidth(dev, ch, (bladerf_bandwidth)std::lround(want), &got),
                      "bladerf_set_bandwidth()"))
            return fail(nullptr);
        actual_bw[i] = (double)got;
        fprintf(stderr, "Bandwidth CH%zu: %.3f MHz\n", i, actual_bw[i] / 1e6);
    }

    if (bladerf_get_frequency_range(dev, ch0, &range) == 0 and range != nullptr) {
        if (vm["freq"].defaulted() and freq < range_min(range))
            freq = range_min(range);
        if (freq < range_min(range) or freq > range_max(range)) {
            fprintf(stderr, "argument error: freq must be between %.0f and %.0f Hz for this bladeRF.\n",
                    range_min(range), range_max(range));
            return fail(nullptr);
        }
    }
    // The bladeRF 2.0 has one RX oscillator for both channels.
    if (not check(bladerf_set_frequency(dev, ch0, (bladerf_frequency)std::llround(freq)), "bladerf_set_frequency()"))
        return fail(nullptr);
    uint64_t actual_freq_u = 0;
    double actual_freq     = freq;
    if (bladerf_get_frequency(dev, ch0, &actual_freq_u) == 0)
        actual_freq = (double)actual_freq_u;
    fprintf(stderr, "RF frequency: %.6f MHz\n", actual_freq / 1e6);

    std::vector<double> actual_gain(nstreams, 0.0);  // set once RX is enabled, see below

    // ---- Reference state, reported as reference_lock in the context ---------

    bool pll_enabled = false;
    bool ext_clock   = false;
    bool ref_locked  = false;
    if (is_bladerf2) {
        bladerf_clock_select sel = CLOCK_SELECT_ONBOARD;
        if (bladerf_get_clock_select(dev, &sel) == 0)
            ext_clock = (sel == CLOCK_SELECT_EXTERNAL);
        bool enabled = false;
        if (bladerf_get_pll_enable(dev, &enabled) == 0)
            pll_enabled = enabled;
    }
    auto read_ref_locked = [&]() {
        if (pll_enabled) {
            bool locked = false;
            if (bladerf_get_pll_lock_state(dev, &locked) == 0)
                return locked;
            return false;
        }
        // An external clock is the reference; there is no lock to read back.
        return ext_clock;
    };
    ref_locked = read_ref_locked();
    fprintf(stderr, "Reference: %s\n",
            pll_enabled ? (ref_locked ? "PLL locked" : "PLL not locked")
            : ext_clock ? "external clock"
                        : "onboard VCTCXO");

    // ---- ZMQ -----------------------------------------------------------------

    uint16_t main_port;
    if (vm.count("port") > 0)
        main_port = port;
    else
        main_port = DEFAULT_MAIN_PORT + MAX_CHANNELS * instance;

    // Checked explicitly: assert() is compiled out in release builds (NDEBUG),
    // so a failed bind (e.g. port already in use) would go unnoticed.
    auto zmq_fail = [&](const char *what, const std::string &endpoint) {
        fprintf(stderr, "Error: unable to %s %s: %s\n", what, endpoint.c_str(), zmq_strerror(errno));
        return fail(nullptr);
    };

    void *context = zmq_ctx_new();
    std::vector<void *> zmq_server;
    for (size_t i = 0; i < (split ? nstreams : 1); i++) {
        void *socket = zmq_socket(context, ZMQ_PUB);
        if (zmq_setsockopt(socket, ZMQ_SNDHWM, &hwm, sizeof hwm) != 0)
            return zmq_fail("set the high water mark on", "the VRT socket");
        const std::string endpoint = "tcp://*:" + std::to_string(main_port + i);
        if (zmq_bind(socket, endpoint.c_str()) != 0)
            return zmq_fail("bind", endpoint);
        zmq_server.push_back(socket);
    }

    void *zmq_control = zmq_socket(context, ZMQ_SUB);
    {
        const std::string endpoint = "tcp://*:" + std::to_string(main_port + 200);
        if (zmq_bind(zmq_control, endpoint.c_str()) != 0)
            return zmq_fail("bind", endpoint);
        zmq_setsockopt(zmq_control, ZMQ_SUBSCRIBE, "", 0);
    }

    void *merge_zmq = zmq_socket(context, ZMQ_SUB);
    if (merge) {
        const std::string endpoint = "tcp://" + merge_address + ":" + std::to_string(merge_port);
        if (zmq_connect(merge_zmq, endpoint.c_str()) != 0)
            return zmq_fail("connect to", endpoint);
        zmq_setsockopt(merge_zmq, ZMQ_SUBSCRIBE, "", 0);
    }

    // ---- Streaming ----------------------------------------------------------

    const bladerf_channel_layout layout = (nstreams == 2) ? BLADERF_RX_X2 : BLADERF_RX_X1;
    if (not check(bladerf_sync_config(dev, layout, BLADERF_FORMAT_SC16_Q11_META, SYNC_NUM_BUFFERS, SYNC_BUFFER_SAMPLES,
                                      SYNC_NUM_TRANSFERS, SYNC_STREAM_TIMEOUT),
                  "bladerf_sync_config()"))
        return fail(nullptr);

    // Samples received during setup are discarded: the reader only queues
    // blocks once rx[].enabled is set, just before the main loop.
    const size_t frames_per_read = SYNC_BUFFER_SAMPLES / nstreams;
    std::vector<vrt_rx_queue> rx(nstreams);
    bladerf_reader reader;
    reader.dev             = dev;
    reader.layout_channels = (unsigned)nstreams;
    reader.read_samples    = SYNC_BUFFER_SAMPLES;
    reader.scale_to_16bit  = (vm.count("raw") == 0);
    for (size_t i = 0; i < nstreams; i++) {
        rx[i].rate       = actual_rate;
        rx[i].max_blocks = std::max<size_t>(64, (size_t)(QUEUE_SECONDS * actual_rate / (double)frames_per_read));
        reader.queues.push_back(&rx[i]);
        // In x1 the single channel is at position 0, in x2 position = hardware channel.
        reader.position.push_back(nstreams == 2 ? (unsigned)hw[i] : 0u);
    }

    int realtime_priority = 0;
    if (vm.count("priority")) {
        // For this thread, and before the reader starts: on Linux it inherits it.
        realtime_priority = vrt_set_realtime_priority(rt_priority);
        if (realtime_priority > 0)
            fprintf(stderr, "Realtime scheduling: SCHED_RR, priority %d\n", realtime_priority);
        else
            fprintf(stderr, "Warning: realtime scheduling is not permitted (on Linux check RLIMIT_RTPRIO, "
                            "/etc/security/limits.d); continuing without.\n");
    }

    // Enable after bladerf_sync_config(), before the first bladerf_sync_rx().
    for (int c : hw) {
        if (not check(bladerf_enable_module(dev, BLADERF_CHANNEL_RX(c), true), "bladerf_enable_module(RX)"))
            return fail(nullptr);
    }

    // Gain mode and gain are set only now. On the bladeRF 2.0 the AD9361 does
    // not take a gain while RX is disabled: it keeps (and reports) its maximum,
    // whatever was requested.
    for (size_t i = 0; i < nstreams; i++) {
        if (not configure_gain(dev, BLADERF_CHANNEL_RX(hw[i]), agc, gains[i], &actual_gain[i]))
            return fail(nullptr);
        bladerf_gain_mode mode = BLADERF_GAIN_DEFAULT;
        const bool have_mode   = bladerf_get_gain_mode(dev, BLADERF_CHANNEL_RX(hw[i]), &mode) == 0;
        const char *mode_text  = not have_mode ? "unknown mode" : mode == BLADERF_GAIN_MGC ? "manual" : "automatic";
        if (bladerf_get_gain_range(dev, BLADERF_CHANNEL_RX(hw[i]), &range) == 0 and range != nullptr)
            fprintf(stderr, "Gain CH%zu: %.0f dB (%s, range %.0f to %.0f dB at this frequency)\n", i, actual_gain[i],
                    mode_text, range_min(range), range_max(range));
        else
            fprintf(stderr, "Gain CH%zu: %.0f dB (%s)\n", i, actual_gain[i], mode_text);
    }

    std::thread reader_handle(reader_thread, &reader);

    // On macOS the threads that were started did not inherit the realtime scheduling.
    vrt_set_realtime_priority_started_threads(realtime_priority);

    auto shutdown_reader = [&]() {
        reader.stop = true;
        if (reader_handle.joinable())
            reader_handle.join();
    };

    // Sleep setup time (the reader keeps draining the device meanwhile)
    {
        const auto until = std::chrono::steady_clock::now() + std::chrono::milliseconds(int64_t(1000 * setup_time));
        while (std::chrono::steady_clock::now() < until and not stop_signal_called and not reader.failed)
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }

    std::cout << "Press Ctrl + C to stop streaming..." << std::endl;

    const size_t samps_per_buff = VRT_SAMPLES_PER_PACKET;

    struct vrt_packet p;
    vrt_init_packet(&p);
    vrt_init_data_packet(&p);

    uint32_t buffer[SIZE];
    // Control and merged messages come from other tools, so they get buffers
    // of their own that are large enough for any VRT packet.
    std::vector<uint32_t> control_buffer(ZMQ_BUFFER_SIZE);
    std::vector<uint8_t> merge_buffer(ZMQ_BUFFER_SIZE);

    /* Warn if not standards compliant */
    if (vrt_is_platform_little_endian()) {
        printf("Warning: little endian support is work in progress.\n");
    }

    // Per VRT stream
    std::vector<vrt_rx_packetizer> packetizer(nstreams, vrt_rx_packetizer(samps_per_buff));
    std::vector<struct vrt_time_ps> time_first_sample(nstreams, {0, 0});
    std::vector<uint32_t> frame_count(nstreams, 0);
    std::vector<char> context_changed(nstreams, 1);
    std::vector<bool> first_frame(nstreams, true);

    const auto start_time = std::chrono::steady_clock::now();
    const auto stop_time  = start_time + std::chrono::milliseconds(int64_t(1000 * total_time));
    std::vector<std::chrono::steady_clock::time_point> last_context(nstreams, start_time);
    auto last_update      = start_time;
    auto last_slow_poll   = start_time;
    auto last_drop_report = start_time;

    uint64_t last_update_samps = 0;
    uint64_t num_total_samps   = 0;  // per channel
    uint64_t dropped_reported  = 0;
    float temperature          = 0;
    bool have_temperature      = false;

    // flush merge queue
    if (merge)
        while (zmq_recv(merge_zmq, merge_buffer.data(), merge_buffer.size(), ZMQ_NOBLOCK) > 0) {
        }

    // Start accepting samples. With --int-second the reader starts at the
    // sample that falls on the next integer second.
    for (auto &q : rx) {
        q.int_second = int_second;
        q.enabled    = true;
    }

    auto send_context = [&](size_t i, const struct vrt_time_ps &t, std::chrono::steady_clock::time_point now) {
        last_context[i] = now;

        struct vrt_packet pc;
        vrt_init_packet(&pc);
        /* Note that context packets cannot have a trailer word. */
        vrt_init_context_packet(&pc);

        pc.fields.integer_seconds_timestamp    = t.seconds;
        pc.fields.fractional_seconds_timestamp = t.frac_ps;
        pc.fields.stream_id                    = split ? 1 : (1u << i);

        pc.if_context.bandwidth                     = actual_bw[i];
        pc.if_context.sample_rate                   = actual_rate;
        pc.if_context.rf_reference_frequency        = actual_freq;
        pc.if_context.rf_reference_frequency_offset = 0;
        pc.if_context.if_reference_frequency        = 0;  // Zero-IF
        pc.if_context.gain.stage1                   = (float)actual_gain[i];
        pc.if_context.gain.stage2                   = 0;

        pc.if_context.state_and_event_indicators.reference_lock  = ref_locked;
        pc.if_context.state_and_event_indicators.calibrated_time = false;

        if (enable_temp and have_temperature) {
            pc.if_context.has.temperature = true;
            pc.if_context.temperature     = temperature;
        }

        pc.if_context.context_field_change_indicator = context_changed[i] != 0;

        pc.header.packet_count = vrt_next_context_count(pc.fields.stream_id, split ? (uint32_t)i : 0);
        const int32_t rv       = vrt_write_packet(&pc, buffer, SIZE, true);
        if (rv < 0) {
            fprintf(stderr, "Failed to write context packet: %s\n", vrt_string_error(rv));
            return;
        }
        zmq_send(zmq_server[split ? i : 0], buffer, rv * 4, 0);
        context_changed[i] = 0;
    };

    // Handle a control context packet (see control_vrt).
    auto handle_control = [&](size_t words) {
        struct vrt_header h;
        struct vrt_fields f;
        int32_t offset     = 0;
        const int32_t size = (int32_t)words;

        int32_t rv = vrt_read_header(control_buffer.data() + offset, size - offset, &h, true);
        if (rv < 0) {
            fprintf(stderr, "Failed to parse header: %s\n", vrt_string_error(rv));
            return;
        }
        offset += rv;
        if (h.packet_type != VRT_PT_IF_CONTEXT)
            return;

        rv = vrt_read_fields(&h, control_buffer.data() + offset, size - offset, &f, true);
        if (rv < 0) {
            fprintf(stderr, "Failed to parse fields section: %s\n", vrt_string_error(rv));
            return;
        }
        offset += rv;

        struct vrt_if_context c;
        rv = vrt_read_if_context(control_buffer.data() + offset, size - offset, &c, true);
        if (rv < 0) {
            fprintf(stderr, "Failed to parse IF context section: %s\n", vrt_string_error(rv));
            return;
        }

        printf("-> Control context received\n");

        // Channel: stream ID bit = position in --channels, as in the data stream
        size_t i = 0;
        while (i < nstreams and not(f.stream_id & (1u << i)))
            i++;
        if (i == nstreams) {
            printf("    Ignoring control context: stream ID 0x%08x matches no RX channel.\n", f.stream_id);
            return;
        }
        printf("    Channel: %zu\n", i);

        if (c.has.rf_reference_frequency) {
            const double want = (double)std::round(c.rf_reference_frequency);
            std::cout << boost::format("    Setting RX Freq: %f MHz...") % (want / 1e6) << std::endl;
            if (check(bladerf_set_frequency(dev, BLADERF_CHANNEL_RX(hw[i]), (bladerf_frequency)want),
                      "bladerf_set_frequency()")) {
                uint64_t got = 0;
                if (bladerf_get_frequency(dev, BLADERF_CHANNEL_RX(hw[i]), &got) == 0)
                    actual_freq = (double)got;
                std::cout << boost::format("    Actual RX Freq: %f MHz...") % (actual_freq / 1e6) << std::endl;
                // One oscillator serves all RX channels of a bladeRF 2.0
                std::fill(context_changed.begin(), context_changed.end(), 1);
            }
        }
        if (c.has.gain) {
            std::cout << boost::format("    Setting RX Gain: %f dB...") % c.gain.stage1 << std::endl;
            if (configure_gain(dev, BLADERF_CHANNEL_RX(hw[i]), false, c.gain.stage1, &actual_gain[i])) {
                std::cout << boost::format("    Actual RX Gain: %f dB...") % actual_gain[i] << std::endl;
                context_changed[i] = 1;
            }
        }
        // Trigger a context update (next)
        last_context[i] = start_time - std::chrono::milliseconds(2 * VRT_CONTEXT_INTERVAL);
    };

    bool done = false;

    while (not stop_signal_called and not done) {

        const auto now = std::chrono::steady_clock::now();

        if (reader.failed) {
            fprintf(stderr, "Error: the bladeRF stopped delivering samples.\n");
            break;
        }

        for (size_t i = 0; i < nstreams; i++) {
            vrt_rx_block block;

            // Wait on the first stream only: the others receive their block at the same moment.
            if (not vrt_rx_pop(&rx[i], &block, &time_first_sample[i], std::chrono::milliseconds(i == 0 ? 1 : 0)))
                continue;

            packetizer[i].feed(block, [&](uint64_t packet_first_sample, bool after_gap) {
                // Samples were lost ahead of this packet: skip a packet count
                // so that consumers see a lost frame.
                if (after_gap)
                    frame_count[i]++;

                // Timestamp of the first sample in the packet, counted in
                // samples from the start of the stream.
                const struct vrt_time_ps time_now =
                    vrt_time_add_samples(time_first_sample[i], packet_first_sample, actual_rate);

                if (first_frame[i]) {
                    std::cout << boost::format("First frame CH%u: %u full secs, %.09f frac secs") % i %
                                     time_now.seconds % ((double)time_now.frac_ps / 1e12)
                              << std::endl;
                    first_frame[i] = false;
                }

                p.body                                = packetizer[i].body.data();
                p.fields.stream_id                    = split ? 1 : (1u << i);
                p.header.packet_count                 = (uint8_t)(frame_count[i] % 16);
                p.fields.integer_seconds_timestamp    = time_now.seconds;
                p.fields.fractional_seconds_timestamp = time_now.frac_ps;

                zmq_msg_t msg;
                zmq_msg_init_size(&msg, SIZE * 4);
                const int32_t written = vrt_write_packet(&p, zmq_msg_data(&msg), SIZE, true);
                if (written < 0)
                    fprintf(stderr, "Failed to write data packet: %s\n", vrt_string_error(written));
                else
                    zmq_msg_send(&msg, zmq_server[split ? i : 0], 0);
                zmq_msg_close(&msg);

                frame_count[i]++;

                if (now - last_context[i] > std::chrono::milliseconds(VRT_CONTEXT_INTERVAL))
                    send_context(i, time_now, now);

                if (i == 0) {
                    num_total_samps += samps_per_buff;
                    last_update_samps += samps_per_buff;
                }

                if (bw_summary) {
                    const auto since = now - last_update;
                    if (i == 0 and since > std::chrono::seconds(1)) {
                        const double measured =
                            double(last_update_samps) / std::chrono::duration<double>(since).count();
                        last_update_samps = 0;
                        last_update       = now;
                        for (size_t k = 0; k < nstreams; k++)
                            print_progress(measured, (unsigned)k, packetizer[k].body.data(), samps_per_buff,
                                           reader.scale_to_16bit ? 32767. : 2047.);
                    }
                }
            });

            vrt_rx_recycle(&rx[i], &block);
        }

        // Once a second: sensors, and the gain that an AGC has settled on.
        if (now - last_slow_poll > std::chrono::seconds(1)) {
            last_slow_poll = now;

            if (enable_temp and is_bladerf2) {
                float t = 0;
                if (bladerf_get_rfic_temperature(dev, &t) == 0) {
                    temperature      = t;
                    have_temperature = true;
                }
            }
            if (pll_enabled) {
                const bool locked = read_ref_locked();
                if (locked != ref_locked) {
                    ref_locked = locked;
                    std::fill(context_changed.begin(), context_changed.end(), 1);
                    printf("Reference lock state changed: %s\n", locked ? "locked" : "unlocked");
                }
            }
            if (agc) {
                for (size_t i = 0; i < nstreams; i++) {
                    bladerf_gain g = 0;
                    if (bladerf_get_gain(dev, BLADERF_CHANNEL_RX(hw[i]), &g) == 0)
                        actual_gain[i] = (double)g;
                }
            }
        }

        // Report lost samples, at most once a second.
        uint64_t dropped_total = reader.frames_missed.load();
        for (size_t i = 0; i < nstreams; i++)
            dropped_total += rx[i].dropped_queue + packetizer[i].dropped_partial;
        if (dropped_total != dropped_reported and now - last_drop_report > std::chrono::seconds(1)) {
            fprintf(stderr, "Warning: lost samples (%llu in total, per channel counts).\n",
                    (unsigned long long)dropped_total);
            dropped_reported = dropped_total;
            last_drop_report = now;
        }

        // Control
        {
            const int len = zmq_recv(zmq_control, control_buffer.data(), control_buffer.size() * 4, ZMQ_NOBLOCK);
            if (len > 0) {
                // zmq_recv() truncates a longer message but returns its full length.
                if ((size_t)len > control_buffer.size() * 4)
                    fprintf(stderr, "Warning: control message of %d bytes is too long, dropped.\n", len);
                else
                    handle_control((size_t)len / 4);
            }
        }

        // Merge
        if (merge) {
            int mergelen;
            while ((mergelen = zmq_recv(merge_zmq, merge_buffer.data(), merge_buffer.size(), ZMQ_NOBLOCK)) > 0) {
                if ((size_t)mergelen > merge_buffer.size()) {
                    fprintf(stderr, "Warning: merged message of %d bytes is too long, dropped.\n", mergelen);
                    continue;
                }
                zmq_msg_t msg;
                zmq_msg_init_size(&msg, mergelen);
                memcpy(zmq_msg_data(&msg), merge_buffer.data(), mergelen);
                zmq_msg_send(&msg, zmq_server[0], 0);
                zmq_msg_close(&msg);
            }
        }

        if (total_num_samps > 0 and num_total_samps >= total_num_samps)
            done = true;
        if (total_time > 0 and now > stop_time)
            done = true;
    }

    const auto actual_stop_time = std::chrono::steady_clock::now();
    const bool stream_failed    = reader.failed;

    shutdown_reader();

    if (stats) {
        std::cout << std::endl;
        const double duration = std::chrono::duration<double>(actual_stop_time - start_time).count();
        std::cout << boost::format("Received %d samples per channel in %f seconds.") % num_total_samps % duration
                  << std::endl;
        std::cout << ((double)num_total_samps / duration / 1e6) << " Msps." << std::endl;

        uint64_t dropped_queue = 0, dropped_partial = 0;
        for (size_t i = 0; i < nstreams; i++) {
            dropped_queue += rx[i].dropped_queue;
            dropped_partial += packetizer[i].dropped_partial;
        }
        std::cout << boost::format("Overruns reported by the bladeRF: %d. Lost %d samples per channel in %d gaps "
                                   "(plus %d in the queue and %d in cut packets, summed over the channels).") %
                         reader.overruns.load() % reader.frames_missed.load() % reader.gap_events.load() %
                         dropped_queue % dropped_partial
                  << std::endl;
    }

    /* clean up */
    for (int c : hw)
        bladerf_enable_module(dev, BLADERF_CHANNEL_RX(c), false);
    if (bias_tee)
        for (int c : hw)
            bladerf_set_bias_tee(dev, BLADERF_CHANNEL_RX(c), false);
    bladerf_close(dev);

    for (void *socket : zmq_server)
        zmq_close(socket);
    zmq_close(zmq_control);
    zmq_close(merge_zmq);
    zmq_ctx_destroy(context);

    // finished
    std::cout << std::endl << "Done!" << std::endl << std::endl;

    return stream_failed ? EXIT_FAILURE : EXIT_SUCCESS;
}
