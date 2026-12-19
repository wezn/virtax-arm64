//! Which interrupt controllers this host can give an arm64 machine, as the
//! host's KVM offers them: a GICv3 with its ITS, a GICv2, or both. A host
//! that gives neither runs no machine, and its worker says it is held up and
//! takes none (InterruptController in the spec).

use virtax_machine::proto::InterruptController;

/// What the worker says holds it up on a host whose KVM offers neither a
/// GICv3 with an ITS nor a GICv2.
pub const NONE_HELD: &str =
    "this host has no GICv3 with an ITS and no GICv2, so it runs no machine";

/// What this host gives a machine of its interrupt controllers, asked of its
/// KVM once.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Given {
    /// Every interrupt controller the host gives: none on x86-64.
    pub controllers: Vec<InterruptController>,
    /// Whether the host is arm64, where a machine needs one.
    pub arm64: bool,
    /// Why KVM could not be asked at all, in words, such as "cannot open
    /// /dev/kvm: Permission denied (os error 13)": then nothing is known of
    /// what the host gives, and that is what holds the worker up.
    pub unasked: Option<String>,
}

impl Given {
    /// What the host gives, asked of its KVM.
    pub fn asked() -> Self {
        let (controllers, unasked) = match offered() {
            Ok(controllers) => (controllers, None),
            Err(unasked) => (Vec::new(), Some(unasked)),
        };
        Self {
            controllers,
            arm64: cfg!(target_arch = "aarch64"),
            unasked,
        }
    }

    /// What holds this worker up for its interrupt controller: on arm64, why
    /// KVM could not be asked when it could not, and otherwise the words of
    /// [`NONE_HELD`] when the host gives neither; none on x86-64, which needs
    /// neither.
    pub fn held(&self) -> Option<String> {
        if !self.arm64 {
            return None;
        }
        match &self.unasked {
            Some(unasked) => Some(unasked.clone()),
            None => self.controllers.is_empty().then(|| String::from(NONE_HELD)),
        }
    }

    /// The list the worker says with what it has: empty when the host gives
    /// a GICv3 alone, as every arm64 worker said before a GICv2 was known,
    /// so that the GICv3 way says exactly what it said; every controller it
    /// gives otherwise.
    pub fn said(&self) -> Vec<i32> {
        match self.controllers.as_slice() {
            [InterruptController::GicV3] | [] => Vec::new(),
            given => given.iter().map(|given| *given as i32).collect(),
        }
    }
}

#[cfg(not(target_arch = "aarch64"))]
fn offered() -> Result<Vec<InterruptController>, String> {
    Ok(Vec::new())
}

/// What the host's KVM makes: a GICv3 and its ITS, a GICv2, asked of a new
/// VM by test, so that nothing is made and nothing is kept; or, in words,
/// why KVM could not be asked.
#[cfg(target_arch = "aarch64")]
fn offered() -> Result<Vec<InterruptController>, String> {
    let kvm = kvm::open().map_err(|error| format!("cannot open /dev/kvm: {error}"))?;
    let mut given = Vec::new();
    let asked = |kinds: &[u32]| {
        kvm::offers(&kvm, kinds).map_err(|error| format!("cannot make a VM of /dev/kvm: {error}"))
    };
    if asked(&[kvm::VGIC_V3, kvm::VGIC_ITS])? {
        given.push(InterruptController::GicV3);
    }
    if asked(&[kvm::VGIC_V2])? {
        given.push(InterruptController::GicV2);
    }
    Ok(given)
}

#[cfg(target_arch = "aarch64")]
mod kvm {
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};

    /// KVM's device types, as linux/kvm.h numbers them.
    pub const VGIC_V2: u32 = 5;
    pub const VGIC_V3: u32 = 7;
    pub const VGIC_ITS: u32 = 8;
    const CREATE_DEVICE_TEST: u32 = 1;

    /// What KVM_CREATE_DEVICE is handed.
    #[repr(C)]
    struct CreateDevice {
        kind: u32,
        fd: u32,
        flags: u32,
    }

    const KVMIO: u64 = 0xAE;
    /// _IO(KVMIO, 0x01).
    const KVM_CREATE_VM: u64 = (KVMIO << 8) | 0x01;
    /// _IOWR(KVMIO, 0xe0, struct kvm_create_device), 12 bytes.
    const KVM_CREATE_DEVICE: u64 = (3 << 30) | (12 << 16) | (KVMIO << 8) | 0xe0;

    /// The host's KVM, opened to be asked.
    pub fn open() -> std::io::Result<std::fs::File> {
        std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open("/dev/kvm")
    }

    /// Whether a new VM of this host's KVM can make each of `kinds`, asked by
    /// test: the kernel says whether it could, and makes nothing.
    pub fn offers(kvm: &std::fs::File, kinds: &[u32]) -> std::io::Result<bool> {
        // SAFETY: KVM_CREATE_VM takes a machine type by value and returns a
        // new file descriptor, or -1.
        let vm = unsafe { libc::ioctl(kvm.as_raw_fd(), KVM_CREATE_VM as libc::c_ulong, 0) };
        if vm < 0 {
            return Err(std::io::Error::last_os_error());
        }
        // SAFETY: the descriptor was just returned to us and nothing else
        // owns it.
        let vm = unsafe { OwnedFd::from_raw_fd(vm) };
        Ok(kinds.iter().all(|kind| {
            let mut asked = CreateDevice {
                kind: *kind,
                fd: 0,
                flags: CREATE_DEVICE_TEST,
            };
            // SAFETY: the argument is a kvm_create_device that lives for the
            // call; with the test flag the kernel writes nothing back.
            let answer = unsafe {
                libc::ioctl(
                    vm.as_raw_fd(),
                    KVM_CREATE_DEVICE as libc::c_ulong,
                    std::ptr::from_mut(&mut asked),
                )
            };
            answer == 0
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::{Given, NONE_HELD};
    use virtax_machine::proto::InterruptController::{GicV2, GicV3};

    fn arm64(controllers: Vec<virtax_machine::proto::InterruptController>) -> Given {
        Given {
            controllers,
            arm64: true,
            unasked: None,
        }
    }

    #[test]
    fn an_x86_64_host_is_never_held_and_says_no_interrupt_controller() {
        let given = Given {
            controllers: Vec::new(),
            arm64: false,
            unasked: None,
        };
        assert_eq!(given.held(), None);
        assert!(given.said().is_empty());
    }

    #[test]
    fn an_arm64_host_whose_kvm_cannot_be_opened_is_held_for_that_and_not_for_its_controllers() {
        let unasked = "cannot open /dev/kvm: Permission denied (os error 13)";
        let given = Given {
            controllers: Vec::new(),
            arm64: true,
            unasked: Some(String::from(unasked)),
        };
        assert_eq!(given.held().as_deref(), Some(unasked));
        assert!(given.said().is_empty());
    }

    #[test]
    fn an_arm64_host_is_held_only_when_it_gives_neither() {
        assert_eq!(arm64(Vec::new()).held().as_deref(), Some(NONE_HELD));
        assert_eq!(arm64(vec![GicV3]).held(), None);
        assert_eq!(arm64(vec![GicV2]).held(), None);
        assert_eq!(arm64(vec![GicV3, GicV2]).held(), None);
    }

    #[test]
    fn a_gicv3_alone_is_said_as_nothing_as_before_and_a_gicv2_is_said() {
        assert!(arm64(vec![GicV3]).said().is_empty());
        assert_eq!(arm64(vec![GicV2]).said(), vec![GicV2 as i32]);
        assert_eq!(
            arm64(vec![GicV3, GicV2]).said(),
            vec![GicV3 as i32, GicV2 as i32]
        );
    }

    /// On an arm64 host the kernel is asked for real: a host with a GICv3 and
    /// its ITS, as the arm hosts virtax is tried on have, gives one and is not
    /// held; where this test cannot open KVM, the worker is held for that.
    #[cfg(target_arch = "aarch64")]
    #[test]
    fn an_arm64_host_with_a_gicv3_and_its_its_gives_it() {
        if let Err(error) = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open("/dev/kvm")
        {
            let held = Given::asked().held();
            assert_eq!(held, Some(format!("cannot open /dev/kvm: {error}")));
            return;
        }
        let given = Given::asked();
        assert!(given.controllers.contains(&GicV3), "{given:?}");
        assert_eq!(given.held(), None);
    }

    #[test]
    fn the_words_say_what_is_missing_and_what_follows() {
        assert_eq!(
            NONE_HELD,
            "this host has no GICv3 with an ITS and no GICv2, so it runs no machine"
        );
    }
}
