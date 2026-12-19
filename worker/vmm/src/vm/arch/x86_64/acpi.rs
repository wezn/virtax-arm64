use acpi_tables::aml::{
    self, AddressSpace, AddressSpaceCacheable, And, BufferData, EISAName, Field, FieldAccessType,
    FieldEntry, FieldLockRule, FieldUpdateRule, IO, If, Interrupt, Local, Memory32Fixed, Method,
    MethodCall, Name, Notify, OpRegion, OpRegionSpace, Package, Path, ResourceTemplate, Return,
    Store, ZERO,
};
use acpi_tables::fadt::{FADTBuilder, Flags};
use acpi_tables::gas::{AccessSize, AddressSpace as Space, GAS};
use acpi_tables::madt::{
    EnabledStatus, IoApic, LocalInterruptController, MADT, ProcessorLocalApic,
};
use acpi_tables::mcfg::MCFG;
use acpi_tables::rsdp::Rsdp;
use acpi_tables::sdt::Sdt;
use acpi_tables::xsdt::XSDT;
use acpi_tables::{Aml, AmlSink};
use vm_memory::{Bytes, GuestAddress, GuestMemoryMmap};

use super::layout;
use super::legacy::{RESET, RESET_VALUE, SLEEP_CONTROL, SLEEP_STATUS, SLEEP_TYPE_OFF};
use crate::vm::Room;
use crate::vm::processors::{EJECT, INSERTING, PRESENT, REMOVING};

const OEM: [u8; 6] = *b"VIRTAX";
const TABLE: [u8; 8] = *b"VIRTAXVM";
const REVISION: u32 = 1;
const GENERATION: &str = "\\_SB_.VGEN";
const GENERATION_CHANGED: u8 = 0x80;
const POWER_BUTTON: &str = "\\_SB_.PWRB";
const BUTTON_PRESSED: u8 = 0x80;
const SLOTS_EVENT: &str = "\\_SB_.PCI0.EVTS";
const SLOTS_CHANGED: &str = "\\_SB_.PCI0.PCNT";
const EJECTED: &str = "\\_SB_.PCI0.B0EJ";
const PROCESSORS_CHANGED: &str = "\\_SB_.CPUS.CSCN";
const MADT_REVISION: u8 = 5;
const DEVICE_CHECK: u8 = 1;
const EJECT_REQUEST: u8 = 3;

struct Raw(Vec<u8>);

impl Aml for Raw {
    fn to_aml_bytes(&self, sink: &mut dyn AmlSink) {
        sink.vec(&self.0);
    }
}

fn slot_name(slot: usize) -> String {
    format!("S{slot:03X}")
}

fn hotplug() -> Raw {
    let mut out = Vec::new();
    let base = layout::HOTPLUG as u32;
    let length = layout::HOTPLUG_SIZE as u32;
    OpRegion::new("PCST".into(), OpRegionSpace::SystemMemory, &base, &length)
        .to_aml_bytes(&mut out);
    Field::new(
        "PCST".into(),
        FieldAccessType::DWord,
        FieldLockRule::NoLock,
        FieldUpdateRule::WriteAsZeroes,
        vec![
            FieldEntry::Named(*b"PCIU", 32),
            FieldEntry::Named(*b"PCID", 32),
            FieldEntry::Named(*b"B0EJ", 32),
            FieldEntry::Named(*b"EVTS", 32),
        ],
    )
    .to_aml_bytes(&mut out);
    for slot in 1..crate::vm::pci::SLOTS {
        let address = (slot as u32) << 16;
        let number = slot as u32;
        let mask = 1u32 << slot;
        let ejected: Path = EJECTED.into();
        let store = Store::new(&ejected, &mask);
        let eject = Method::new("_EJ0".into(), 1, false, vec![&store]);
        let names = [
            Name::new("_ADR".into(), &address),
            Name::new("_SUN".into(), &number),
        ];
        aml::Device::new(
            slot_name(slot).as_str().into(),
            vec![&names[0], &names[1], &eject],
        )
        .to_aml_bytes(&mut out);
    }
    let up = Local(0);
    let down = Local(1);
    let read_up: Path = "PCIU".into();
    let read_down: Path = "PCID".into();
    let store_up = Store::new(&up, &read_up);
    let store_down = Store::new(&down, &read_down);
    let mut checks = Vec::new();
    for slot in 1..crate::vm::pci::SLOTS {
        let mut check = Vec::new();
        let mask = 1u32 << slot;
        let path: Path = slot_name(slot).as_str().into();
        If::new(
            &And::new(&ZERO, &up, &mask),
            vec![&Notify::new(&path, &DEVICE_CHECK)],
        )
        .to_aml_bytes(&mut check);
        If::new(
            &And::new(&ZERO, &down, &mask),
            vec![&Notify::new(&path, &EJECT_REQUEST)],
        )
        .to_aml_bytes(&mut check);
        checks.push(Raw(check));
    }
    let mut body: Vec<&dyn Aml> = vec![&store_up, &store_down];
    body.extend(checks.iter().map(|check| check as &dyn Aml));
    Method::new("PCNT".into(), 0, true, body).to_aml_bytes(&mut out);
    Raw(out)
}

fn processor_name(id: u8) -> String {
    format!("C{id:03X}")
}

fn processor_field(id: u8) -> String {
    format!("P{id:03X}")
}

fn local_apic(id: u8, flags: u8) -> Vec<u8> {
    vec![0, 8, id, id, flags, 0, 0, 0]
}

fn processors(room: Room) -> Raw {
    let mut out = Vec::new();
    let base = layout::PROCESSORS as u32;
    let length = 4 * u32::from(room.cpus);
    OpRegion::new("PRST".into(), OpRegionSpace::SystemMemory, &base, &length)
        .to_aml_bytes(&mut out);
    let fields: Vec<[u8; 4]> = (0..room.cpus)
        .map(|id| {
            let mut name = [0; 4];
            name.copy_from_slice(processor_field(id).as_bytes());
            name
        })
        .collect();
    Field::new(
        "PRST".into(),
        FieldAccessType::DWord,
        FieldLockRule::NoLock,
        FieldUpdateRule::WriteAsZeroes,
        fields
            .iter()
            .map(|name| FieldEntry::Named(*name, 32))
            .collect(),
    )
    .to_aml_bytes(&mut out);
    let hid: aml::AmlStr = "ACPI0007";
    for id in 0..room.cpus {
        let field: Path = processor_field(id).as_str().into();
        let uid = u32::from(id);
        let mat = BufferData::new(local_apic(id, 1));
        let present = And::new(&ZERO, &field, &PRESENT);
        let yes = Return::new(&0x0fu8);
        let no = Return::new(&ZERO);
        let is_present = If::new(&present, vec![&yes]);
        let status = Method::new("_STA".into(), 0, false, vec![&is_present, &no]);
        let eject = Store::new(&field, &EJECT);
        let ejecting = Method::new("_EJ0".into(), 1, false, vec![&eject]);
        let names = [
            Name::new("_HID".into(), &hid),
            Name::new("_UID".into(), &uid),
            Name::new("_MAT".into(), &mat),
        ];
        aml::Device::new(
            processor_name(id).as_str().into(),
            vec![&names[0], &names[1], &names[2], &status, &ejecting],
        )
        .to_aml_bytes(&mut out);
    }
    let seen = Local(0);
    let mut checks = Vec::new();
    for id in 0..room.cpus {
        let mut check = Vec::new();
        let field: Path = processor_field(id).as_str().into();
        let path: Path = processor_name(id).as_str().into();
        Store::new(&seen, &field).to_aml_bytes(&mut check);
        let clear_inserting = Store::new(&field, &INSERTING);
        let clear_removing = Store::new(&field, &REMOVING);
        If::new(
            &And::new(&ZERO, &seen, &INSERTING),
            vec![&clear_inserting, &Notify::new(&path, &DEVICE_CHECK)],
        )
        .to_aml_bytes(&mut check);
        If::new(
            &And::new(&ZERO, &seen, &REMOVING),
            vec![&clear_removing, &Notify::new(&path, &EJECT_REQUEST)],
        )
        .to_aml_bytes(&mut check);
        checks.push(Raw(check));
    }
    Method::new(
        "CSCN".into(),
        0,
        true,
        checks.iter().map(|check| check as &dyn Aml).collect(),
    )
    .to_aml_bytes(&mut out);
    Raw(out)
}

fn bytes(table: &dyn Aml) -> Vec<u8> {
    let mut sink = Vec::new();
    table.to_aml_bytes(&mut sink);
    sink
}

fn dsdt(size: u64, room: Room) -> Vec<u8> {
    let mmio64 = layout::mmio64(size, room.memory);
    let buses = AddressSpace::new_bus_number(0u16, 0u16);
    let low = AddressSpace::new_memory(
        AddressSpaceCacheable::NotCacheable,
        true,
        layout::MMIO32 as u32,
        (layout::MMIO32 + layout::MMIO32_SIZE - 1) as u32,
        None,
    );
    let high = AddressSpace::new_memory(
        AddressSpaceCacheable::NotCacheable,
        true,
        mmio64,
        mmio64 + layout::MMIO64_SIZE - 1,
        None,
    );
    let pci_resources = ResourceTemplate::new(vec![&buses, &low, &high]);
    let pci_hid = EISAName::new("PNP0A08");
    let pci_cid = EISAName::new("PNP0A03");
    let pci_names = [
        Name::new("_HID".into(), &pci_hid),
        Name::new("_CID".into(), &pci_cid),
        Name::new("_ADR".into(), &0u32),
        Name::new("_SEG".into(), &0u32),
        Name::new("_UID".into(), &0u32),
        Name::new("_BBN".into(), &0u32),
        Name::new("_CRS".into(), &pci_resources),
    ];
    let slots = hotplug();
    let mut pci_children: Vec<&dyn Aml> = pci_names.iter().map(|name| name as &dyn Aml).collect();
    pci_children.push(&slots);
    let pci = aml::Device::new("_SB_.PCI0".into(), pci_children);

    let serial_ports = IO::new(layout::SERIAL, layout::SERIAL, 1, 8);
    let serial_interrupt = Interrupt::new(true, true, false, false, layout::SERIAL_IRQ);
    let serial_resources = ResourceTemplate::new(vec![&serial_ports, &serial_interrupt]);
    let serial_hid = EISAName::new("PNP0501");
    let serial_names = [
        Name::new("_HID".into(), &serial_hid),
        Name::new("_UID".into(), &0u32),
        Name::new("_CRS".into(), &serial_resources),
    ];
    let serial = aml::Device::new(
        "_SB_.COM1".into(),
        serial_names.iter().map(|name| name as &dyn Aml).collect(),
    );

    let ecam = Memory32Fixed::new(false, layout::ECAM as u32, layout::ECAM_SIZE as u32);
    let hotplug_registers =
        Memory32Fixed::new(true, layout::HOTPLUG as u32, layout::HOTPLUG_SIZE as u32);
    let processor_registers = Memory32Fixed::new(
        true,
        layout::PROCESSORS as u32,
        layout::PROCESSORS_SIZE as u32,
    );
    let reserved_resources =
        ResourceTemplate::new(vec![&ecam, &hotplug_registers, &processor_registers]);
    let reserved_hid = EISAName::new("PNP0C02");
    let reserved_names = [
        Name::new("_HID".into(), &reserved_hid),
        Name::new("_UID".into(), &1u32),
        Name::new("_CRS".into(), &reserved_resources),
    ];
    let reserved = aml::Device::new(
        "_SB_.MRES".into(),
        reserved_names.iter().map(|name| name as &dyn Aml).collect(),
    );

    let generation_low = (layout::GENERATION & 0xffff_ffff) as u32;
    let generation_high = (layout::GENERATION >> 32) as u32;
    let generation_address = Package::new(vec![&generation_low, &generation_high]);
    let generation_return = Return::new(&generation_address);
    let generation_hid: aml::AmlStr = "VMGENCTR";
    let generation_cid: aml::AmlStr = "VM_Gen_Counter";
    let generation_names = [
        Name::new("_HID".into(), &generation_hid),
        Name::new("_CID".into(), &generation_cid),
        Name::new("_DDN".into(), &generation_cid),
    ];
    let generation_method = Method::new("ADDR".into(), 0, false, vec![&generation_return]);
    let mut generation_children: Vec<&dyn Aml> = generation_names
        .iter()
        .map(|name| name as &dyn Aml)
        .collect();
    generation_children.push(&generation_method);
    let generation = aml::Device::new(GENERATION.into(), generation_children);

    let event_interrupt = Interrupt::new(true, true, false, false, layout::EVENT_IRQ);
    let event_resources = ResourceTemplate::new(vec![&event_interrupt]);
    let event_hid: aml::AmlStr = "ACPI0013";
    let event_names = [
        Name::new("_HID".into(), &event_hid),
        Name::new("_UID".into(), &0u32),
        Name::new("_CRS".into(), &event_resources),
    ];
    let generation_path: Path = GENERATION.into();
    let changed = Notify::new(&generation_path, &GENERATION_CHANGED);
    let events = Local(0);
    let read_events: Path = SLOTS_EVENT.into();
    let take_events = Store::new(&events, &read_events);
    let generation_bit = crate::vm::hotplug::Event::Generation as u32;
    let slots_bit = crate::vm::hotplug::Event::Slots as u32;
    let is_generation = And::new(&ZERO, &events, &generation_bit);
    let generation_event = If::new(&is_generation, vec![&changed]);
    let slots_changed = MethodCall::new(SLOTS_CHANGED.into(), vec![]);
    let is_slots = And::new(&ZERO, &events, &slots_bit);
    let slots_event = If::new(&is_slots, vec![&slots_changed]);
    let processors_bit = crate::vm::hotplug::Event::Processors as u32;
    let processors_changed = MethodCall::new(PROCESSORS_CHANGED.into(), vec![]);
    let is_processors = And::new(&ZERO, &events, &processors_bit);
    let processors_event = If::new(&is_processors, vec![&processors_changed]);
    let power_bit = crate::vm::hotplug::Event::Power as u32;
    let power_path: Path = POWER_BUTTON.into();
    let pressed = Notify::new(&power_path, &BUTTON_PRESSED);
    let is_power = And::new(&ZERO, &events, &power_bit);
    let power_event = If::new(&is_power, vec![&pressed]);
    let event_method = Method::new(
        "_EVT".into(),
        1,
        true,
        vec![
            &take_events,
            &generation_event,
            &slots_event,
            &processors_event,
            &power_event,
        ],
    );
    let mut event_children: Vec<&dyn Aml> =
        event_names.iter().map(|name| name as &dyn Aml).collect();
    event_children.push(&event_method);
    let event_device = aml::Device::new("_SB_.GED_".into(), event_children);

    let container_hid: aml::AmlStr = "ACPI0010";
    let container_cid = EISAName::new("PNP0A05");
    let container_names = [
        Name::new("_HID".into(), &container_hid),
        Name::new("_CID".into(), &container_cid),
    ];
    let processor_devices = processors(room);
    let mut container_children: Vec<&dyn Aml> = container_names
        .iter()
        .map(|name| name as &dyn Aml)
        .collect();
    container_children.push(&processor_devices);
    let container = aml::Device::new("_SB_.CPUS".into(), container_children);

    let button_hid = EISAName::new("PNP0C0C");
    let button_names = [
        Name::new("_HID".into(), &button_hid),
        Name::new("_UID".into(), &0u32),
    ];
    let button = aml::Device::new(
        POWER_BUTTON.into(),
        button_names.iter().map(|name| name as &dyn Aml).collect(),
    );

    let sleep = Package::new(vec![&SLEEP_TYPE_OFF, &0u8, &0u8, &0u8]);
    let off = Name::new("_S5_".into(), &sleep);
    let mut body = Vec::new();
    for item in [
        &off as &dyn Aml,
        &pci,
        &serial,
        &reserved,
        &generation,
        &container,
        &button,
        &event_device,
    ] {
        item.to_aml_bytes(&mut body);
    }
    let mut table = Sdt::new(*b"DSDT", 36, 6, OEM, TABLE, REVISION);
    table.append_slice(&body);
    table.as_slice().to_vec()
}

fn fadt(dsdt: u64, timer: Option<u16>) -> Vec<u8> {
    let port = |address: u16| {
        GAS::new(
            Space::SystemIo,
            8,
            0,
            AccessSize::ByteAccess,
            u64::from(address),
        )
    };
    let mut builder = FADTBuilder::new(OEM, TABLE, REVISION)
        .dsdt_64(dsdt)
        .flag(Flags::HwReducedAcpi)
        .flag(Flags::ResetRegSup)
        .flag(Flags::PwrButton)
        .flag(Flags::SlpButton);
    builder.reset_reg = port(layout::POWER + RESET);
    builder.reset_value = RESET_VALUE;
    builder.sleep_control_reg = port(layout::POWER + SLEEP_CONTROL);
    builder.sleep_status_reg = port(layout::POWER + SLEEP_STATUS);
    builder.hypervisor_vendor_identity = u64::from_le_bytes(*b"VIRTAX\0\0").into();
    if let Some(timer) = timer {
        builder.pm_tmr_blk = u32::from(timer).into();
        builder.pm_tmr_len = 4;
        builder.x_pm_tmr_blk = GAS::new(
            Space::SystemIo,
            32,
            0,
            AccessSize::DwordAccess,
            u64::from(timer),
        );
    }
    bytes(&builder.finalize())
}

fn madt(cpus: u8, room: Room) -> Vec<u8> {
    let mut table = MADT::new(
        OEM,
        TABLE,
        REVISION,
        LocalInterruptController::Address(layout::LAPIC as u32),
    );
    for id in 0..room.cpus.max(cpus) {
        let status = if id < cpus {
            EnabledStatus::Enabled
        } else {
            EnabledStatus::DisabledOnlineCapable
        };
        table.add_structure(ProcessorLocalApic::new(id, id, status));
    }
    table.add_structure(IoApic::new(0, layout::IOAPIC as u32, 0));
    let mut table = bytes(&table);
    revise(&mut table, MADT_REVISION);
    table
}

fn revise(table: &mut [u8], revision: u8) {
    const REVISION_AT: usize = 8;
    const CHECKSUM_AT: usize = 9;
    table[REVISION_AT] = revision;
    table[CHECKSUM_AT] = 0;
    let sum = table.iter().fold(0u8, |sum, byte| sum.wrapping_add(*byte));
    table[CHECKSUM_AT] = 0u8.wrapping_sub(sum);
}

fn mcfg() -> Vec<u8> {
    let mut table = MCFG::new(OEM, TABLE, REVISION);
    table.add_ecam(layout::ECAM, 0, 0, 0);
    bytes(&table)
}

pub fn write(
    memory: &GuestMemoryMmap,
    size: u64,
    cpus: u8,
    room: Room,
    timer: Option<u16>,
) -> anyhow::Result<()> {
    let mut at = layout::ACPI + 0x100;
    let mut place = |table: Vec<u8>| -> anyhow::Result<u64> {
        let here = at;
        anyhow::ensure!(
            here + table.len() as u64 <= layout::ACPI_END,
            "the ACPI tables do not fit below 1 MiB"
        );
        memory.write_slice(&table, GuestAddress(here))?;
        at = (here + table.len() as u64).next_multiple_of(16);
        Ok(here)
    };
    let dsdt = place(dsdt(size, room))?;
    let fadt = place(fadt(dsdt, timer))?;
    let madt = place(madt(cpus, room))?;
    let mcfg = place(mcfg())?;
    let mut xsdt = XSDT::new(OEM, TABLE, REVISION);
    for entry in [fadt, madt, mcfg] {
        xsdt.add_entry(entry);
    }
    let xsdt = place(bytes(&xsdt))?;
    memory.write_slice(&bytes(&Rsdp::new(OEM, xsdt)), GuestAddress(layout::ACPI))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn has(table: &[u8], name: &[u8]) -> bool {
        table.windows(name.len()).any(|window| window == name)
    }

    #[test]
    fn only_a_machine_with_the_acpi_timer_names_it() {
        const PM_TMR_BLK: usize = 76;
        const PM_TMR_LEN: usize = 91;
        let without = fadt(0x1000, None);
        assert_eq!(&without[PM_TMR_BLK..PM_TMR_BLK + 4], &[0; 4]);
        assert_eq!(without[PM_TMR_LEN], 0);
        let with = fadt(0x1000, Some(0x608));
        assert_eq!(&with[PM_TMR_BLK..PM_TMR_BLK + 4], &0x608u32.to_le_bytes());
        assert_eq!(with[PM_TMR_LEN], 4);
        assert_eq!(with.len(), without.len());
    }

    #[test]
    fn every_slot_can_be_plugged_and_ejected() {
        let table = dsdt(1 << 30, Room::none(2));
        for name in [
            &b"PCST"[..],
            b"PCIU",
            b"PCID",
            b"B0EJ",
            b"EVTS",
            b"PCNT",
            b"_EJ0",
            b"S001",
            b"S01F",
        ] {
            assert!(
                has(&table, name),
                "the DSDT lacks {}",
                String::from_utf8_lossy(name)
            );
        }
        assert!(!has(&table, b"S020"));
    }

    #[test]
    fn every_processor_up_to_the_most_has_a_device_and_answers_the_scan() {
        let table = dsdt(1 << 30, Room::none(4));
        for name in [
            &b"CPUS"[..],
            b"ACPI0010",
            b"ACPI0007",
            b"PRST",
            b"CSCN",
            b"C000",
            b"C003",
            b"P003",
            b"_MAT",
        ] {
            assert!(
                has(&table, name),
                "the DSDT lacks {}",
                String::from_utf8_lossy(name)
            );
        }
        assert!(!has(&table, b"C004"));
    }

    #[test]
    fn processors_beyond_those_running_are_online_capable_in_a_revised_madt() {
        let table = madt(2, Room::none(4));
        assert_eq!(table[8], MADT_REVISION);
        assert_eq!(
            table.iter().fold(0u8, |sum, byte| sum.wrapping_add(*byte)),
            0
        );
        let flags: Vec<u8> = table[44..]
            .chunks(8)
            .take_while(|entry| entry[0] == 0)
            .map(|entry| entry[4])
            .collect();
        assert_eq!(flags, [1, 1, 2, 2]);
    }

    #[test]
    fn the_tables_of_the_most_processors_fit_below_the_smbios_tables() {
        let memory = GuestMemoryMmap::from_ranges(&[(GuestAddress(0), 1 << 20)]).unwrap();
        write(&memory, 1 << 20, 255, Room::none(255), None).unwrap();
    }
}
