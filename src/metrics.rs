//! Amostras de processo para benchmarks (sysinfo).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use sysinfo::{Pid, ProcessRefreshKind, ProcessesToUpdate, System};

/// Leituras de I/O de disco acumuladas pelo processo (quando suportado pelo SO).
#[derive(Clone, Copy, Debug, Default, serde::Serialize)]
pub struct DiskIo {
    pub read_bytes: u64,
    pub written_bytes: u64,
}

/// Métricas agregadas de uma fase (tempo, pico de RAM, I/O em disco, pico de CPU %).
#[derive(Clone, Debug, Default, serde::Serialize)]
pub struct PhaseMetrics {
    pub duration_ms: u64,
    pub peak_memory_bytes: u64,
    pub disk_read_bytes: u64,
    pub disk_write_bytes: u64,
    /// Pico observado entre amostras (`cpu_usage` do sysinfo, % de um núcleo).
    pub peak_cpu_percent: f32,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct ProcessMetrics {
    pub memory_bytes: u64,
    pub disk: DiskIo,
    pub cpu_percent: f32,
}

impl ProcessMetrics {
    pub fn sample(sys: &mut System, pid: Pid) -> Option<Self> {
        sys.refresh_processes_specifics(
            ProcessesToUpdate::Some(&[pid]),
            true,
            ProcessRefreshKind::everything(),
        );
        let p = sys.process(pid)?;
        let mem = p.memory();
        let d = p.disk_usage();
        Some(Self {
            memory_bytes: mem,
            disk: DiskIo {
                read_bytes: d.read_bytes,
                written_bytes: d.written_bytes,
            },
            cpu_percent: p.cpu_usage(),
        })
    }
}

/// Delta entre duas amostras de I/O (assume contadores monotónicos).
pub fn disk_io_delta(before: DiskIo, after: DiskIo) -> DiskIo {
    DiskIo {
        read_bytes: after.read_bytes.saturating_sub(before.read_bytes),
        written_bytes: after.written_bytes.saturating_sub(before.written_bytes),
    }
}

fn sampler_loop(pid: Pid, interval: Duration, stop: Arc<AtomicBool>) -> (u64, f32) {
    let mut sys = System::new();
    let mut peak_mem: u64 = 0;
    let mut peak_cpu: f32 = 0.0;
    while !stop.load(Ordering::SeqCst) {
        if let Some(m) = ProcessMetrics::sample(&mut sys, pid) {
            peak_mem = peak_mem.max(m.memory_bytes);
            peak_cpu = peak_cpu.max(m.cpu_percent);
        }
        std::thread::sleep(interval);
    }
    if let Some(m) = ProcessMetrics::sample(&mut sys, pid) {
        peak_mem = peak_mem.max(m.memory_bytes);
        peak_cpu = peak_cpu.max(m.cpu_percent);
    }
    (peak_mem, peak_cpu)
}

/// Executa `f` no processo atual e mede duração, pico de RAM, pico de CPU e delta de I/O em disco.
pub async fn measure_async_phase<F, T>(interval: Duration, f: F) -> (PhaseMetrics, T)
where
    F: std::future::Future<Output = T>,
{
    let pid = Pid::from_u32(std::process::id());
    let mut sys = System::new();
    let io_before = ProcessMetrics::sample(&mut sys, pid).map(|m| m.disk).unwrap_or_default();

    let stop = Arc::new(AtomicBool::new(false));
    let stop_c = stop.clone();
    let sampler = std::thread::spawn(move || sampler_loop(pid, interval, stop_c));

    let start = Instant::now();
    let out = f.await;
    let duration_ms = start.elapsed().as_millis() as u64;

    stop.store(true, Ordering::SeqCst);
    let (peak_mem, peak_cpu) = sampler.join().unwrap_or((0, 0.0));

    let io_after = ProcessMetrics::sample(&mut sys, pid).map(|m| m.disk).unwrap_or_default();
    let d = disk_io_delta(io_before, io_after);

    (
        PhaseMetrics {
            duration_ms,
            peak_memory_bytes: peak_mem,
            disk_read_bytes: d.read_bytes,
            disk_write_bytes: d.written_bytes,
            peak_cpu_percent: peak_cpu,
        },
        out,
    )
}

/// Executa um comando filho e mede métricas no PID do filho.
pub fn measure_child_phase(interval: Duration, mut cmd: std::process::Command) -> anyhow::Result<(PhaseMetrics, std::process::ExitStatus)> {
    let mut child = cmd.spawn()?;
    let pid = Pid::from_u32(child.id());
    let mut sys = System::new();
    let io_before = ProcessMetrics::sample(&mut sys, pid).map(|m| m.disk).unwrap_or_default();

    let stop = Arc::new(AtomicBool::new(false));
    let stop_c = stop.clone();
    let sampler = std::thread::spawn(move || sampler_loop(pid, interval, stop_c));

    let start = Instant::now();
    let status = child.wait()?;
    let duration_ms = start.elapsed().as_millis() as u64;

    stop.store(true, Ordering::SeqCst);
    let (peak_mem, peak_cpu) = sampler.join().unwrap_or((0, 0.0));

    let io_after = ProcessMetrics::sample(&mut sys, pid).map(|m| m.disk).unwrap_or_default();
    let d = disk_io_delta(io_before, io_after);

    let metrics = PhaseMetrics {
        duration_ms,
        peak_memory_bytes: peak_mem,
        disk_read_bytes: d.read_bytes,
        disk_write_bytes: d.written_bytes,
        peak_cpu_percent: peak_cpu,
    };
    Ok((metrics, status))
}
