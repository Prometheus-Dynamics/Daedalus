//! Zero-alloc tests for `PowerMetrics` (`tag = 0x09`), `EnergyMeter`, and host `FleetTelemetry`
//! power ingestion (ASCII, Markdown, and RFC 8259 JSON).

use daedalus_abi::counting::counted;
use daedalus_cpu::chip::wire::{TAG_POWER_METRICS, WIRE_VERSION, WireError};
use daedalus_cpu::chip::{EnergyMeter, PowerMetrics, StrBuf};

static STATIC_ENERGY: EnergyMeter = EnergyMeter::new();

#[test]
fn power_metrics_wire_0x09_round_trips_24_bytes_formats_hud_and_allocates_nothing() {
    assert_eq!(PowerMetrics::WIRE_LEN, 24);
    assert_eq!(PowerMetrics::EMPTY.energy_mwh(), 0);
    assert_eq!(STATIC_ENERGY.samples(), 0);

    // Overflow-safe exact pure-u32 V*I/1000 math across normal and extreme inputs.
    assert_eq!(PowerMetrics::power_mw_from_vi(5_000, 420), 2_100);
    assert_eq!(PowerMetrics::power_mw_from_vi(5_120, 1_234), 6_318);
    assert_eq!(PowerMetrics::power_mw_from_vi(5_000, -350), 1_750);
    assert_eq!(PowerMetrics::power_mw_from_vi(65_535, 65_535), 4_294_836);

    let sample = PowerMetrics {
        bus_mv: 5_020,
        current_ma: 420,
        power_mw: 2_108,
        energy_uwh: 12_420,
        peak_power_mw: 3_450,
        flags: PowerMetrics::FLAG_OVERCURRENT,
    };
    let regen = PowerMetrics {
        bus_mv: 5_999,
        current_ma: -250,
        power_mw: 1_500,
        energy_uwh: 0,
        peak_power_mw: 1_500,
        flags: 0,
    };

    let mut wire = [0u8; PowerMetrics::WIRE_LEN];
    let mut hud = StrBuf::<48>::new();
    let mut hud_regen = StrBuf::<48>::new();
    let mut hud_short = StrBuf::<10>::new();

    let ((len, decoded, ok1, ok2, ok_short), allocated) = counted(|| {
        let len = sample.encode(&mut wire).unwrap();
        let decoded = PowerMetrics::decode(&wire[..len]).unwrap();
        let ok1 = sample.format_hud(&mut hud);
        let ok2 = regen.format_hud(&mut hud_regen);
        let ok_short = sample.format_hud(&mut hud_short);
        (len, decoded, ok1, ok2, ok_short)
    });

    assert_eq!(allocated, 0);
    assert_eq!(len, PowerMetrics::WIRE_LEN);
    assert_eq!(wire[0], TAG_POWER_METRICS);
    assert_eq!(wire[1], WIRE_VERSION);
    assert_eq!(decoded, sample);
    assert_eq!(decoded.energy_mwh(), 12);
    assert_eq!(decoded.energy_mwh_x10(), 124);
    assert!(decoded.is_overcurrent());
    assert!(!decoded.is_undervolt());
    assert!(!decoded.is_charging());
    assert!(regen.is_charging());

    assert!(ok1);
    assert_eq!(hud.as_str(), "5.02V 420mA 2108mW 12.4mWh");
    assert!(ok2);
    // 5_999 mV rounds cleanly with carry to 6.00V; zero energy omits mWh suffix.
    assert_eq!(hud_regen.as_str(), "6.00V -250mA 1500mW");
    assert!(!ok_short);
    assert!(hud_short.is_truncated());

    // Malformed / truncated / bad reserved / bad version frames are rejected.
    assert_eq!(PowerMetrics::decode(&wire[..23]), Err(WireError));
    let mut bad_tag = wire;
    bad_tag[0] = 0x08;
    assert_eq!(PowerMetrics::decode(&bad_tag), Err(WireError));
    let mut bad_ver = wire;
    bad_ver[1] = WIRE_VERSION + 1;
    assert_eq!(PowerMetrics::decode(&bad_ver), Err(WireError));
    let mut bad_res = wire;
    bad_res[6] = 1;
    assert_eq!(PowerMetrics::decode(&bad_res), Err(WireError));
    assert_eq!(sample.encode(&mut [0u8; 20]), Err(WireError));
}

#[test]
fn energy_meter_integrates_exact_uwh_across_short_ticks_wraparound_and_large_dt_with_zero_alloc() {
    let mut meter = EnergyMeter::new();
    let mut wrap_meter = EnergyMeter::new();
    let mut hud = StrBuf::<48>::new();

    let ((snap_short, snap_wrap, snap_large, hud_ok), allocated) = counted(|| {
        // 1_000 short ticks of 36 ms @ 100 mW = 3_600_000 mW*ms = EXACTLY 1_000 uWh (1 mWh).
        for _ in 0..1_000u32 {
            meter.record_ms(36, 5_000, 20, 100);
        }
        let snap_short = meter.snapshot();

        // Wrapping u32 microsecond clock across u32::MAX: 3_600 steps of 1_000 us @ 1_000 mW
        // = 3_600_000 mW*ms = EXACTLY 1_000 uWh (1 mWh).
        let start = u32::MAX - 500_000;
        wrap_meter.record_at_us(start, 5_000, 200, 1_000);
        for step in 1..=3_600u32 {
            let ts = start.wrapping_add(step.wrapping_mul(1_000));
            wrap_meter.record_at_us(ts, 5_000, 200, 1_000);
        }
        let snap_wrap = wrap_meter.snapshot();

        // Large dt_ms & high power (100 W for 1 hour = 100_000 mWh = 100_000_000 uWh) via pure u32.
        let mut big = EnergyMeter::with_ema_shift(0);
        big.set_flags(PowerMetrics::FLAG_UNDERVOLT);
        let snap_large = big.record_ms(3_600_000, 12_000, 8_333, 100_000);
        let hud_ok = meter.format_hud(&mut hud);
        (snap_short, snap_wrap, snap_large, hud_ok)
    });

    assert_eq!(allocated, 0);
    assert_eq!(snap_short.energy_uwh, 1_000);
    assert_eq!(snap_short.energy_mwh(), 1);
    assert_eq!(meter.avg_power_mw(), 100);
    assert_eq!(meter.peak_power_mw(), 100);
    assert_eq!(meter.samples(), 1_000);
    assert!(hud_ok);
    assert_eq!(hud.as_str(), "5.00V 20mA 100mW 1.0mWh");

    assert_eq!(snap_wrap.energy_uwh, 1_000);
    assert_eq!(snap_wrap.energy_mwh(), 1);

    assert_eq!(snap_large.energy_uwh, 100_000_000);
    assert_eq!(snap_large.energy_mwh(), 100_000);
    assert!(snap_large.is_undervolt());

    // record_vi_ms computes power from V*I and auto-marks FLAG_CHARGING on negative current.
    meter.reset();
    assert_eq!(meter.energy_uwh(), 0);
    assert_eq!(meter.samples(), 0);
    let chg = meter.record_vi_ms(3_600, 5_000, -400);
    assert_eq!(chg.power_mw, 2_000);
    assert_eq!(chg.energy_uwh, 2_000);
    assert!(chg.is_charging());
}

#[cfg(all(feature = "std", feature = "chip-params"))]
#[test]
fn power_metrics_0x09_flows_through_chip_wire_frame_and_fleet_ascii_markdown_json() {
    use daedalus_cpu::param_host::{
        ChipWireFrame, FleetTelemetry, NamedChipWireFrame, decode_chip_frame,
        decode_chip_frame_named,
    };

    let pwr = PowerMetrics {
        bus_mv: 5_050,
        current_ma: 620,
        power_mw: 3_131,
        energy_uwh: 45_600,
        peak_power_mw: 4_200,
        flags: 0,
    };
    let mut raw = [0u8; PowerMetrics::WIRE_LEN];
    let n = pwr.encode(&mut raw).unwrap();

    assert_eq!(
        decode_chip_frame(&raw[..n]).unwrap(),
        ChipWireFrame::PowerMetrics(pwr)
    );
    assert_eq!(
        decode_chip_frame_named(&[], &raw[..n]).unwrap(),
        NamedChipWireFrame::PowerMetrics(pwr)
    );

    let mut fleet = FleetTelemetry::new();
    fleet.ingest_bytes("board-a", 1_000, &raw[..n]).unwrap();
    fleet.ingest(
        "board-b",
        1_000,
        ChipWireFrame::DeviceStats(daedalus_cpu::chip::DeviceStats {
            fps_x10: 600,
            avg_us: 16_000,
            p50_us: 15_800,
            p90_us: 16_200,
            p99_us: 17_000,
            max_us: 17_500,
            ..daedalus_cpu::chip::DeviceStats::EMPTY
        }),
    );

    let rec_a = fleet.device("board-a").unwrap();
    assert_eq!(rec_a.power_metrics, Some(pwr));
    assert_eq!(fleet.device("board-b").unwrap().power_metrics, None);

    let ascii = fleet.format_table(1_500, 2_000);
    assert!(ascii.contains("PWR_mW"));
    assert!(ascii.contains("3131"));

    let md = fleet.format_markdown(1_500, 2_000);
    assert!(md.starts_with("| DEVICE | STATUS | STREAM |"));
    assert!(md.contains("| PWR_mW |"));
    assert!(md.contains("| board-a | OK |"));
    assert!(md.contains("| 3131 |"));
    assert!(!md.contains("MIN"));

    let json = fleet.to_json(1_500, 2_000);
    assert!(json.contains("\"power_metrics\":{\"bus_mv\":5050,\"current_ma\":620,\"power_mw\":3131,\"energy_uwh\":45600,\"energy_mwh\":46,\"peak_power_mw\":4200,\"flags\":0,\"charging\":false,\"overcurrent\":false,\"undervolt\":false}"));
    assert!(json.contains("\"device_id\":\"board-b\""));
    assert!(json.contains("\"power_metrics\":null"));
}
