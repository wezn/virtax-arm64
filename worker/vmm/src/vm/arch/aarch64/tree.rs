//! The device tree a machine started by kernel is given: its processors,
//! memory, the GICv3 and its ITS, the timer, the serial port and the PCI
//! root, after the kernel's bindings under
//! Documentation/devicetree/bindings.

use super::fdt::{Tree, Unfinished};
use super::layout;
use crate::proto::saved::InterruptController;

const GIC: u32 = 1;
const ITS: u32 = 2;
const V2M: u32 = 4;
const PERIPHERAL_CLOCK: u32 = 3;
const PERIPHERAL_HZ: u32 = 24_000_000;
const SPI: u32 = 0;
const PPI: u32 = 1;
const EDGE_RISING: u32 = 1;
const LEVEL_HIGH: u32 = 4;
const TIMER_PPIS: [u32; 4] = [13, 14, 11, 10];
const MEMORY_32: u32 = 0x0200_0000;
const MEMORY_64: u32 = 0x0300_0000;
const DEVICE_IDS: u32 = 0x1_0000;
const SERIAL_CLOCK: u32 = 1_843_200;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Machine<'a> {
    pub cpus: u8,
    pub made: u8,
    pub size: u64,
    pub command_line: &'a str,
    pub initramfs: Option<(u64, u64)>,
    pub windows: &'a [(u64, u64)],
    pub controller: InterruptController,
}

/// The affinity KVM gives processor `id` when it is made (reset_mpidr in
/// arch/arm64/kvm/sys_regs.c), as the cpu node's reg names it.
pub fn affinity(id: u8) -> u32 {
    (u32::from(id >> 4) << 8) | u32::from(id & 0x0f)
}

fn halves(value: u64) -> [u32; 2] {
    [(value >> 32) as u32, value as u32]
}

fn pair(at: u64, size: u64) -> Vec<u32> {
    halves(at).into_iter().chain(halves(size)).collect()
}

pub fn write(machine: &Machine<'_>) -> Result<Vec<u8>, Unfinished> {
    let mut tree = Tree::default();
    tree.begin("");
    tree.text("compatible", "linux,dummy-virt");
    tree.text("model", "virtax");
    tree.cell("#address-cells", 2);
    tree.cell("#size-cells", 2);
    tree.cell("interrupt-parent", GIC);

    tree.begin("chosen");
    tree.text("bootargs", machine.command_line);
    tree.text("stdout-path", &format!("/uart@{:x}", layout::SERIAL));
    tree.cell("linux,pci-probe-only", 1);
    if let Some((start, end)) = machine.initramfs {
        tree.quad("linux,initrd-start", start);
        tree.quad("linux,initrd-end", end);
    }
    tree.end();

    tree.begin("reserved-memory");
    tree.cell("#address-cells", 2);
    tree.cell("#size-cells", 2);
    tree.empty("ranges");
    tree.begin(&format!("virtax@{:x}", layout::COMEBACK));
    tree.cells("reg", &pair(layout::COMEBACK, layout::RESERVED_SIZE));
    tree.empty("no-map");
    tree.end();
    tree.end();

    tree.begin(&format!("memory@{:x}", layout::RAM));
    tree.text("device_type", "memory");
    tree.cells("reg", &pair(layout::RAM, machine.size));
    tree.end();

    tree.begin("cpus");
    tree.cell("#address-cells", 1);
    tree.cell("#size-cells", 0);
    for id in 0..machine.cpus {
        tree.begin(&format!("cpu@{:x}", affinity(id)));
        tree.text("device_type", "cpu");
        tree.text("compatible", "arm,arm-v8");
        tree.text("enable-method", "psci");
        tree.cell("reg", affinity(id));
        tree.end();
    }
    tree.end();

    tree.begin("psci");
    tree.texts("compatible", &["arm,psci-1.0", "arm,psci-0.2"]);
    tree.text("method", "hvc");
    tree.end();

    tree.begin("timer");
    tree.text("compatible", "arm,armv8-timer");
    tree.empty("always-on");
    // A GICv2's PPI names the processors it reaches in bits 15:8 of its flags
    // (GIC_CPU_MASK_SIMPLE, the arm,gic binding); a GICv3's does not.
    let reach = match machine.controller {
        InterruptController::GicV3 => 0,
        InterruptController::GicV2 => ((1_u32 << machine.made.min(8)) - 1) << 8,
    };
    let timers: Vec<u32> = TIMER_PPIS
        .iter()
        .flat_map(|ppi| [PPI, *ppi, LEVEL_HIGH | reach])
        .collect();
    tree.cells("interrupts", &timers);
    tree.end();

    match machine.controller {
        InterruptController::GicV3 => gic_v3(&mut tree, machine),
        InterruptController::GicV2 => gic_v2(&mut tree),
    }

    tree.begin(&format!("uart@{:x}", layout::SERIAL));
    tree.text("compatible", "ns16550a");
    tree.cells("reg", &pair(layout::SERIAL, layout::SERIAL_SIZE));
    tree.cells("interrupts", &[SPI, layout::SERIAL_SPI, EDGE_RISING]);
    tree.cell("clock-frequency", SERIAL_CLOCK);
    tree.end();

    tree.begin("apb-pclk");
    tree.text("compatible", "fixed-clock");
    tree.cell("#clock-cells", 0);
    tree.cell("clock-frequency", PERIPHERAL_HZ);
    tree.text("clock-output-names", "clk24mhz");
    tree.cell("phandle", PERIPHERAL_CLOCK);
    tree.end();

    tree.begin(&format!("rtc@{:x}", layout::CLOCK));
    tree.texts("compatible", &["arm,pl031", "arm,primecell"]);
    tree.cells("reg", &pair(layout::CLOCK, layout::CLOCK_SIZE));
    tree.cells("interrupts", &[SPI, layout::CLOCK_SPI, LEVEL_HIGH]);
    tree.cell("clocks", PERIPHERAL_CLOCK);
    tree.text("clock-names", "apb_pclk");
    tree.end();

    tree.begin(&format!("comeback@{:x}", layout::COMEBACK));
    tree.text("compatible", "virtax,comeback");
    tree.cells("reg", &pair(layout::COMEBACK, layout::RESERVED_SIZE));
    tree.cells("interrupts", &[SPI, layout::COMEBACK_SPI, EDGE_RISING]);
    tree.end();

    tree.begin(&format!("slots@{:x}", layout::HOTPLUG));
    tree.text("compatible", "virtax,slots");
    tree.cells("reg", &pair(layout::HOTPLUG, layout::HOTPLUG_SIZE));
    tree.end();

    tree.begin(&format!("vmgenid@{:x}", layout::GENERATION));
    tree.text("compatible", "microsoft,vmgenid");
    tree.cells("reg", &pair(layout::GENERATION, 0x1000));
    tree.cells("interrupts", &[SPI, layout::EVENT_SPI, EDGE_RISING]);
    tree.end();

    tree.begin(&format!("pcie@{:x}", layout::ECAM));
    tree.text("compatible", "pci-host-ecam-generic");
    tree.text("device_type", "pci");
    tree.cell("#address-cells", 3);
    tree.cell("#size-cells", 2);
    tree.cell("#interrupt-cells", 1);
    tree.cells("bus-range", &[0, 0]);
    tree.cell("linux,pci-domain", 0);
    tree.empty("dma-coherent");
    tree.cells("reg", &pair(layout::ECAM, layout::ECAM_SIZE));
    let ranges: Vec<u32> = machine
        .windows
        .iter()
        .flat_map(|(at, size)| {
            let kind = match at + size <= 1 << 32 {
                true => MEMORY_32,
                false => MEMORY_64,
            };
            std::iter::once(kind)
                .chain(halves(*at))
                .chain(halves(*at))
                .chain(halves(*size))
        })
        .collect();
    tree.cells("ranges", &ranges);
    match machine.controller {
        InterruptController::GicV3 => tree.cells("msi-map", &[0, ITS, 0, DEVICE_IDS]),
        InterruptController::GicV2 => tree.cell("msi-parent", V2M),
    }
    tree.end();

    tree.end();
    tree.finish()
}

/// The GICv3 and its ITS (arm,gic-v3 and arm,gic-v3-its).
fn gic_v3(tree: &mut Tree, machine: &Machine<'_>) {
    tree.begin(&format!("intc@{:x}", layout::GIC_DISTRIBUTOR));
    tree.text("compatible", "arm,gic-v3");
    tree.empty("interrupt-controller");
    tree.cell("#interrupt-cells", 3);
    tree.cell("#address-cells", 2);
    tree.cell("#size-cells", 2);
    tree.empty("ranges");
    let mut reg = pair(layout::GIC_DISTRIBUTOR, layout::GIC_DISTRIBUTOR_SIZE);
    reg.extend(pair(
        layout::GIC_REDISTRIBUTORS,
        layout::redistributors(machine.made),
    ));
    tree.cells("reg", &reg);
    tree.cell("phandle", GIC);
    tree.begin(&format!("its@{:x}", layout::GIC_ITS));
    tree.text("compatible", "arm,gic-v3-its");
    tree.empty("msi-controller");
    tree.cell("#msi-cells", 1);
    tree.cells("reg", &pair(layout::GIC_ITS, layout::GIC_ITS_SIZE));
    tree.cell("phandle", ITS);
    tree.end();
    tree.end();
}

/// The GICv2 (arm,cortex-a15-gic: the distributor and the CPU interface)
/// and its GICv2m frame (arm,gic-v2m-frame), which says its SPIs itself as
/// well as in its MSI_TYPER.
fn gic_v2(tree: &mut Tree) {
    tree.begin(&format!("intc@{:x}", layout::GIC_DISTRIBUTOR));
    tree.text("compatible", "arm,cortex-a15-gic");
    tree.empty("interrupt-controller");
    tree.cell("#interrupt-cells", 3);
    tree.cell("#address-cells", 2);
    tree.cell("#size-cells", 2);
    tree.empty("ranges");
    let mut reg = pair(layout::GIC_DISTRIBUTOR, layout::GIC_V2_DISTRIBUTOR_SIZE);
    reg.extend(pair(layout::GIC_V2_CPU, layout::GIC_V2_CPU_SIZE));
    tree.cells("reg", &reg);
    tree.cell("phandle", GIC);
    tree.begin(&format!("v2m@{:x}", layout::GIC_V2M));
    tree.text("compatible", "arm,gic-v2m-frame");
    tree.empty("msi-controller");
    tree.cells("reg", &pair(layout::GIC_V2M, layout::GIC_V2M_SIZE));
    tree.cell("arm,msi-base-spi", layout::V2M_FIRST_SPI);
    tree.cell("arm,msi-num-spis", layout::V2M_SPIS);
    tree.cell("phandle", V2M);
    tree.end();
    tree.end();
}

#[cfg(test)]
mod tests {
    use super::*;

    fn machine(windows: &[(u64, u64)]) -> Machine<'_> {
        Machine {
            cpus: 18,
            made: 24,
            size: 1 << 30,
            command_line: "console=ttyS0",
            initramfs: Some((0xa000_0000, 0xa010_0000)),
            windows,
            controller: InterruptController::GicV3,
        }
    }

    fn contains(haystack: &[u8], needle: &[u8]) -> bool {
        haystack
            .windows(needle.len())
            .any(|window| window == needle)
    }

    #[test]
    fn processors_past_fifteen_take_the_next_affinity() {
        assert_eq!(affinity(0), 0);
        assert_eq!(affinity(15), 0x0f);
        assert_eq!(affinity(16), 0x100);
        assert_eq!(affinity(17), 0x101);
    }

    #[test]
    fn the_tree_names_every_device_a_kernel_needs_to_start() {
        let windows = [(layout::MMIO32, layout::MMIO32_SIZE), (3 << 30, 1 << 30)];
        let bytes = write(&machine(&windows)).unwrap();
        assert_eq!(&bytes[..4], &0xd00d_feed_u32.to_be_bytes());
        for needle in [
            &b"cpu@101\0"[..],
            b"arm,gic-v3\0",
            b"arm,gic-v3-its\0",
            b"arm,psci-0.2\0",
            b"arm,armv8-timer\0",
            b"ns16550a\0",
            b"pci-host-ecam-generic\0",
            b"console=ttyS0\0",
            b"/uart@9000000\0",
            b"msi-map\0",
            b"linux,initrd-start\0",
            b"microsoft,vmgenid\0",
            b"arm,pl031\0",
            b"slots@30100000\0",
            b"virtax,slots\0",
        ] {
            assert!(
                contains(&bytes, needle),
                "{}",
                String::from_utf8_lossy(needle)
            );
        }
        assert!(!contains(&bytes, b"cpu@102\0"));
    }

    #[test]
    fn a_machine_with_a_gic_v2_has_its_gic_and_its_frame_and_nothing_of_a_gic_v3() {
        let windows = [(layout::MMIO32, layout::MMIO32_SIZE)];
        let bytes = write(&Machine {
            cpus: 4,
            made: 8,
            controller: InterruptController::GicV2,
            ..machine(&windows)
        })
        .unwrap();
        for needle in [
            &b"arm,cortex-a15-gic\0"[..],
            b"arm,gic-v2m-frame\0",
            b"msi-controller\0",
            b"msi-parent\0",
            b"arm,msi-base-spi\0",
            b"arm,msi-num-spis\0",
            b"v2m@8020000\0",
        ] {
            assert!(
                contains(&bytes, needle),
                "{}",
                String::from_utf8_lossy(needle)
            );
        }
        for absent in [&b"arm,gic-v3\0"[..], b"arm,gic-v3-its\0", b"msi-map\0"] {
            assert!(
                !contains(&bytes, absent),
                "{}",
                String::from_utf8_lossy(absent)
            );
        }
        let mut reg = Vec::new();
        for cell in pair(layout::GIC_DISTRIBUTOR, layout::GIC_V2_DISTRIBUTOR_SIZE)
            .into_iter()
            .chain(pair(layout::GIC_V2_CPU, layout::GIC_V2_CPU_SIZE))
        {
            reg.extend_from_slice(&cell.to_be_bytes());
        }
        assert!(
            contains(&bytes, &reg),
            "the distributor and the CPU interface"
        );
        let mut timer = Vec::new();
        for cell in [PPI, 13, LEVEL_HIGH | (0xff << 8)] {
            timer.extend_from_slice(&cell.to_be_bytes());
        }
        assert!(
            contains(&bytes, &timer),
            "the timer reaches all 8 processors"
        );
    }

    #[test]
    fn a_machine_with_a_gic_v3_is_given_the_tree_it_was_given_before() {
        let windows = [(layout::MMIO32, layout::MMIO32_SIZE)];
        let bytes = write(&machine(&windows)).unwrap();
        assert!(!contains(&bytes, b"arm,cortex-a15-gic\0"));
        assert!(!contains(&bytes, b"msi-parent\0"));
        let mut timer = Vec::new();
        for cell in [PPI, 13, LEVEL_HIGH] {
            timer.extend_from_slice(&cell.to_be_bytes());
        }
        assert!(
            contains(&bytes, &timer),
            "no processor mask on a GICv3's PPIs"
        );
    }

    #[test]
    fn the_redistributors_cover_every_processor_made_not_only_those_present() {
        let bytes = write(&machine(&[])).unwrap();
        let mut reg = Vec::new();
        for cell in pair(layout::GIC_REDISTRIBUTORS, layout::redistributors(24)) {
            reg.extend_from_slice(&cell.to_be_bytes());
        }
        assert!(contains(&bytes, &reg));
    }

    #[test]
    fn the_comeback_pages_are_kept_out_of_the_kernel_s_memory() {
        let bytes = write(&machine(&[])).unwrap();
        assert!(contains(&bytes, b"virtax@80000000\0"));
        assert!(contains(&bytes, b"no-map\0"));
        assert_eq!(&bytes[40..56], &[0; 16]);
    }

    #[test]
    fn a_window_above_four_gib_is_sixty_four_bit_memory() {
        let windows = [(layout::MMIO32, layout::MMIO32_SIZE), (5 << 30, 1 << 30)];
        let bytes = write(&machine(&windows)).unwrap();
        let mut low = MEMORY_32.to_be_bytes().to_vec();
        low.extend_from_slice(&0_u32.to_be_bytes());
        low.extend_from_slice(&(layout::MMIO32 as u32).to_be_bytes());
        assert!(contains(&bytes, &low));
        let mut high = MEMORY_64.to_be_bytes().to_vec();
        high.extend_from_slice(&1_u32.to_be_bytes());
        high.extend_from_slice(&(1_u32 << 30).to_be_bytes());
        assert!(contains(&bytes, &high));
    }
}
