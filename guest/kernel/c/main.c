#define pr_fmt(fmt) KBUILD_MODNAME ": " fmt

#include <linux/atomic.h>
#include <linux/fs.h>
#include <linux/init.h>
#include <linux/io.h>
#include <linux/irq_work.h>
#include <linux/kthread.h>
#include <linux/kobject.h>
#include <linux/module.h>
#include <linux/mutex.h>
#include <linux/pid.h>
#include <linux/random.h>
#include <linux/sched/signal.h>
#include <linux/sysfs.h>
#include <linux/time64.h>
#include <linux/timekeeping.h>
#include <linux/workqueue.h>
#ifdef CONFIG_X86
#include <asm/nmi.h>

#define VIRTAX_PAGE 0xd0000UL
#else
#include <linux/cpu.h>
#include <linux/interrupt.h>
#include <linux/mod_devicetable.h>
#include <linux/of.h>
#include <linux/of_address.h>
#include <linux/pci.h>
#include <linux/platform_device.h>
#include <linux/string.h>
#endif
#define VIRTAX_SIGNAL 40
#define VIRTAX_RANDOM 64

struct virtax_page;

struct virtax_taken {
	u64 sequence;
	u64 time;
	u32 why;
	u8 random[VIRTAX_RANDOM];
	u64 resumes;
	u64 resumed;
};

int virtax_guest_ready(const struct virtax_page *page);
u64 virtax_guest_sequence(const struct virtax_page *page);
u64 virtax_guest_resumes(const struct virtax_page *page);
void virtax_guest_know_resumes(struct virtax_page *page);
void virtax_guest_know_slots(struct virtax_page *page);
void virtax_guest_forget_slots(struct virtax_page *page);
void virtax_guest_take(struct virtax_page *page, struct virtax_taken *taken);
const char *virtax_guest_why(u32 why);
void virtax_guest_forget(struct virtax_taken *taken);
void virtax_guest_know_reseeds(struct virtax_page *page);
void virtax_guest_forget_reseeds(struct virtax_page *page);
static void take_randomness(void);
void virtax_guest_random(const struct virtax_page *page, u8 random[VIRTAX_RANDOM]);

static struct virtax_page *page;
static atomic64_t seen;
static atomic64_t seen_resumes;
static DEFINE_MUTEX(lock);
static u64 last_sequence;
static u64 last_resumes;
static u32 last_why;
static struct kobject *directory;

static void set_clock(u64 time, struct timespec64 *clock, int *set)
{
	*clock = ns_to_timespec64(time);
	*set = do_settimeofday64(clock);
}

static void restore(struct work_struct *work)
{
	struct virtax_taken taken;
	struct timespec64 clock;
	struct pid *init;
	bool carried;
	int set, told = -ESRCH;

	mutex_lock(&lock);
	virtax_guest_take(page, &taken);
	carried = taken.sequence != last_sequence;
	if (!carried && taken.resumes == last_resumes) {
		virtax_guest_forget(&taken);
		mutex_unlock(&lock);
		return;
	}
	if (!carried) {
		set_clock(taken.resumed, &clock, &set);
		virtax_guest_forget(&taken);
		last_resumes = taken.resumes;
		mutex_unlock(&lock);
		pr_info("resumed %llu: clock %s to %ptTs\n", taken.resumes,
			set ? "not set" : "set", &clock.tv_sec);
		return;
	}
	set_clock(taken.resumes != last_resumes ? max(taken.time, taken.resumed) : taken.time,
		  &clock, &set);
	add_hwgenerator_randomness(taken.random, sizeof(taken.random),
				   sizeof(taken.random) * 8, false);
	virtax_guest_forget(&taken);
	last_sequence = taken.sequence;
	last_why = taken.why;
	last_resumes = taken.resumes;
	mutex_unlock(&lock);

	init = find_get_pid(1);
	if (init) {
		told = kill_pid(init, VIRTAX_SIGNAL, 1);
		put_pid(init);
	}
	pr_info("%s %llu: clock %s to %ptTs, %d random bytes given, init %s with signal %d\n",
		virtax_guest_why(taken.why), taken.sequence,
		set ? "not set" : "set", &clock.tv_sec, VIRTAX_RANDOM,
		told ? "not told" : "told", VIRTAX_SIGNAL);
}

static DECLARE_WORK(restoring, restore);

#ifdef CONFIG_X86
/* The hotplug's registers, at the vmm's fixed address on x86-64. */
#define VIRTAX_HOTPLUG 0xe0100000UL
#define VIRTAX_HOTPLUG_EVENTS 0xc

static void __iomem *hotplug;
static atomic_t carried_heard = ATOMIC_INIT(0);

static void queue(struct irq_work *work)
{
	if (atomic_xchg(&carried_heard, 0))
		take_randomness();
	schedule_work(&restoring);
}

static DEFINE_IRQ_WORK(queueing, queue);
#endif

/*
 * A carry's new randomness is taken on the processor the carry is told on,
 * before that processor runs anything else of the machine: a thread of the
 * highest real-time class bound to it is woken where the notice is taken,
 * and the processor goes to it before it goes back to whatever it ran. It
 * mixes the vmm's fresh bytes into the kernel's pool and has the kernel
 * reseed its generator from it, so that every later draw on any processor
 * is of the new seed, and then rings the vmm (the generation's bit written
 * to the hotplug's EVENTS), which holds the machine's other processors until
 * it does. The restore that follows gives the same bytes again, credited.
 */
#define VIRTAX_EVENT_GENERATION 1

static struct task_struct *reseeder;
static struct file *urandom;
static void __iomem *ring;
static atomic_t to_reseed = ATOMIC_INIT(0);

static int reseed(void *unused)
{
	u8 random[VIRTAX_RANDOM];
	long reseeded;

	while (!kthread_should_stop()) {
		set_current_state(TASK_INTERRUPTIBLE);
		if (!atomic_xchg(&to_reseed, 0)) {
			schedule();
			continue;
		}
		__set_current_state(TASK_RUNNING);
		virtax_guest_random(page, random);
		add_device_randomness(random, sizeof(random));
		memzero_explicit(random, sizeof(random));
		reseeded = urandom->f_op->unlocked_ioctl(urandom, RNDRESEEDCRNG, 0);
		writel(VIRTAX_EVENT_GENERATION, ring);
		if (reseeded)
			pr_warn("the kernel's generator was not reseeded at the carry: %ld\n", reseeded);
	}
	__set_current_state(TASK_RUNNING);
	return 0;
}

/* Where the carry is heard, on processor 0: its new randomness is taken next. */
static void take_randomness(void)
{
	if (!reseeder)
		return;
	atomic_set(&to_reseed, 1);
	wake_up_process(reseeder);
}

/*
 * Starts taking carries' randomness, ringing at `rung` (the hotplug's EVENTS),
 * and says so to the vmm; without a generator to reseed, a ring or the
 * thread, nothing is said and the vmm holds no processor.
 */
static void start_reseeding(void __iomem *rung)
{
	struct task_struct *thread;

	if (!rung)
		return;
	urandom = filp_open("/dev/urandom", O_RDONLY, 0);
	if (IS_ERR(urandom) || !urandom->f_op->unlocked_ioctl) {
		pr_warn("/dev/urandom cannot be opened: a carry's randomness is taken by the work that follows its notice\n");
		if (!IS_ERR(urandom))
			filp_close(urandom, NULL);
		urandom = NULL;
		return;
	}
	thread = kthread_create(reseed, NULL, "virtax-reseed");
	if (IS_ERR(thread)) {
		filp_close(urandom, NULL);
		urandom = NULL;
		return;
	}
	kthread_bind(thread, 0);
	sched_set_fifo(thread);
	ring = rung;
	reseeder = thread;
	wake_up_process(thread);
	virtax_guest_know_reseeds(page);
}

static void stop_reseeding(void)
{
	if (reseeder) {
		virtax_guest_forget_reseeds(page);
		kthread_stop(reseeder);
	}
	reseeder = NULL;
	if (urandom)
		filp_close(urandom, NULL);
	urandom = NULL;
}

static bool changed(atomic64_t *seen_value, u64 now)
{
	u64 before = atomic64_read(seen_value);

	return now != before && atomic64_cmpxchg(seen_value, before, now) == before;
}

#ifdef CONFIG_X86
static int nmi(unsigned int type, struct pt_regs *regs)
{
	bool carried = changed(&seen, virtax_guest_sequence(page));
	bool resumed = changed(&seen_resumes, virtax_guest_resumes(page));

	if (!carried && !resumed)
		return NMI_DONE;
	if (carried)
		atomic_set(&carried_heard, 1);
	irq_work_queue(&queueing);
	return NMI_HANDLED;
}

#endif

static ssize_t restored_show(struct kobject *object, struct kobj_attribute *attribute,
			     char *buffer)
{
	ssize_t length;

	mutex_lock(&lock);
	length = sysfs_emit(buffer, "%llu %s\n", last_sequence, virtax_guest_why(last_why));
	mutex_unlock(&lock);
	return length;
}

static struct kobj_attribute restored = __ATTR_RO_MODE(restored, 0444);

#ifdef CONFIG_X86

static int __init virtax_guest_init(void)
{
	int error;

	page = memremap(VIRTAX_PAGE, PAGE_SIZE, MEMREMAP_WB);
	if (!page)
		return -ENOMEM;
	if (!virtax_guest_ready(page)) {
		error = -ENODEV;
		goto unmap;
	}
	atomic64_set(&seen, virtax_guest_sequence(page));
	last_sequence = atomic64_read(&seen);
	atomic64_set(&seen_resumes, virtax_guest_resumes(page));
	last_resumes = atomic64_read(&seen_resumes);
	directory = kobject_create_and_add("virtax", kernel_kobj);
	if (!directory) {
		error = -ENOMEM;
		goto unmap;
	}
	error = sysfs_create_file(directory, &restored.attr);
	if (error)
		goto remove;
	error = register_nmi_handler(NMI_LOCAL, nmi, 0, "virtax");
	if (error)
		goto remove;
	virtax_guest_know_resumes(page);
	hotplug = ioremap(VIRTAX_HOTPLUG, PAGE_SIZE);
	start_reseeding(hotplug ? hotplug + VIRTAX_HOTPLUG_EVENTS : NULL);
	pr_info("ready at sequence %llu%s\n", last_sequence,
		reseeder ? ", taking carries' randomness first" : "");
	return 0;
remove:
	kobject_put(directory);
unmap:
	memunmap(page);
	return error;
}

static void __exit virtax_guest_exit(void)
{
	unregister_nmi_handler(NMI_LOCAL, "virtax");
	irq_work_sync(&queueing);
	stop_reseeding();
	if (hotplug)
		iounmap(hotplug);
	cancel_work_sync(&restoring);
	kobject_put(directory);
	memunmap(page);
}

module_init(virtax_guest_init);
module_exit(virtax_guest_exit);
#else
/*
 * On arm64 the vmm names the page and its notice in the device tree, a node
 * "virtax,comeback": the page is its first region and the notice an edge
 * interrupt, where x86 has a page at a fixed address and an NMI. The page
 * also holds the processors the machine is to run: the module brings each of
 * them online and takes each other one offline, as the kernel does on x86 on
 * ACPI's notice, and shows the set as /sys/kernel/virtax/processors.
 */
#define VIRTAX_PROCESSORS 256

void virtax_guest_processors(const struct virtax_page *page, u64 set[VIRTAX_PROCESSORS / 64]);
bool virtax_guest_none_given(const u64 set[VIRTAX_PROCESSORS / 64]);
bool virtax_guest_given(const u64 set[VIRTAX_PROCESSORS / 64], u32 cpu);
u64 virtax_guest_affinity(u32 cpu);

static u64 given[VIRTAX_PROCESSORS / 64];

static ssize_t processors_show(struct kobject *object, struct kobj_attribute *attribute,
			       char *buffer)
{
	u64 set[VIRTAX_PROCESSORS / 64];

	virtax_guest_processors(page, set);
	return sysfs_emit(buffer, "%*pbl\n", VIRTAX_PROCESSORS, (unsigned long *)set);
}

static struct kobj_attribute processors = __ATTR_RO_MODE(processors, 0444);

static void follow(struct work_struct *work);

/*
 * Whether each processor the kernel numbers n is the device tree's cpu with
 * the hardware id of the vmm's processor n, as the set's bit n means it. When
 * one is not, the set is not followed at all: no processor is ever brought
 * online or taken offline for another's bit.
 */
static bool in_order(void)
{
	unsigned int cpu;

	for_each_possible_cpu(cpu) {
		struct device_node *node = of_get_cpu_node(cpu, NULL);
		u64 id = U64_MAX;

		if (node) {
			int cells = of_n_addr_cells(node), length;
			const __be32 *reg = of_get_property(node, "reg", &length);

			if (reg && length >= cells * (int)sizeof(*reg))
				id = of_read_number(reg, cells);
			of_node_put(node);
		}
		if (id != virtax_guest_affinity(cpu)) {
			pr_err("processor %u is %#llx in the device tree, not %#llx as the vmm numbers it: the processors given are not followed\n",
			       cpu, id, virtax_guest_affinity(cpu));
			return false;
		}
	}
	return true;
}

static bool followed;

static DECLARE_DELAYED_WORK(following, follow);

/*
 * Sets the vmm has given since the work last ran: the interrupt counts them,
 * and the work tells /sys/kernel/virtax/processors's readers, since
 * sysfs_notify sleeps (it takes kernfs's rwsem) and so has no place in the
 * interrupt.
 */
static atomic_t regivens = ATOMIC_INIT(0);

/* The longest wait between two tries of what the kernel refuses. */
#define VIRTAX_RETRY_MOST (64 * HZ)

/*
 * Each processor the page gives is brought online and each other one taken
 * offline, but processor 0, which always runs. A set of no processor is a vmm
 * that keeps none, and changes nothing. What the kernel refuses (a processor
 * busy to take offline) is tried again a second later, then after twice as
 * long each time, up to a minute, and said once, until a try succeeds or the
 * vmm gives a set again.
 */
static void follow(struct work_struct *work)
{
	static unsigned long wait;
	static bool said;
	u64 set[VIRTAX_PROCESSORS / 64];
	unsigned int cpu;
	bool again = false;

	if (atomic_xchg(&regivens, 0)) {
		sysfs_notify(directory, NULL, "processors");
		wait = 0;
		said = false;
	}
	if (!followed)
		return;
	virtax_guest_processors(page, set);
	if (virtax_guest_none_given(set))
		return;
	for_each_possible_cpu(cpu) {
		bool wanted = virtax_guest_given(set, cpu);
		int error;

		if (wanted == cpu_online(cpu))
			continue;
		error = wanted ? add_cpu(cpu) : remove_cpu(cpu);
		if (error) {
			if (!said)
				pr_warn("processor %u not %s: %d, tried again after 1 s, then twice as long each time up to %d s, said this once\n",
					cpu, wanted ? "brought online" : "taken offline", error,
					VIRTAX_RETRY_MOST / HZ);
			said = true;
			again = true;
			continue;
		}
		pr_info("processor %u %s, as given\n", cpu, wanted ? "online" : "offline");
	}
	if (!again) {
		wait = 0;
		said = false;
		return;
	}
	wait = wait ? min(wait * 2, (unsigned long)VIRTAX_RETRY_MOST) : HZ;
	mod_delayed_work(system_wq, &following, wait);
}

/*
 * The slots of bus 0 of the machine's PCI host (slot n is device n, function
 * 0), as the vmm tells their changes at "virtax,slots": four little-endian
 * words, the slots that came, those to go and why the line rose (each read
 * and cleared), and the slots the guest let go (written). The vmm sets a
 * coming device's BARs before it says so, as the host is probe-only, and
 * takes a going device away only once the guest has written its slot back.
 */
#define VIRTAX_SLOTS_UP 0x0
#define VIRTAX_SLOTS_DOWN 0x4
#define VIRTAX_SLOTS_EJECTED 0x8
#define VIRTAX_SLOTS_EVENTS 0xc
#define VIRTAX_EVENT_SLOTS 2
#define VIRTAX_SLOTS 32

static void __iomem *slots;
static atomic_t slots_up = ATOMIC_INIT(0);
static atomic_t slots_down = ATOMIC_INIT(0);
/* Bus 0 is to be scanned once whatever the slots say: set as the module loads. */
static atomic_t slots_scan = ATOMIC_INIT(0);

/*
 * Each slot to go has its device stopped and removed, if it has one, and is
 * written back as let go; then bus 0 is scanned again for the slots that
 * came. Those going first, so that a slot that went and came back between
 * two runs is found anew.
 */
/*
 * Bus 0 scanned again as the kernel scans it at boot: on a host whose
 * configuration is kept (probe-only, as the vmm's is), each new device's
 * BARs are claimed where the vmm set them before anything is assigned, so
 * that only what nobody set is given an address; pci_rescan_bus would
 * assign them all afresh.
 */
static void found(struct pci_bus *bus)
{
	pci_scan_child_bus(bus);
	if (pci_has_flag(PCI_PROBE_ONLY) || pci_find_host_bridge(bus)->preserve_config)
		pci_bus_claim_resources(bus);
	pci_assign_unassigned_bus_resources(bus);
	pci_bus_add_devices(bus);
}

static void plug(struct work_struct *work)
{
	u32 down = atomic_xchg(&slots_down, 0);
	u32 up = atomic_xchg(&slots_up, 0);
	bool scan = atomic_xchg(&slots_scan, 0);
	u32 ejected = 0;
	unsigned int slot;

	if (!down && !up && !scan)
		return;
	pci_lock_rescan_remove();
	for (slot = 0; slot < VIRTAX_SLOTS; slot++) {
		struct pci_dev *device;

		if (!(down & BIT(slot)))
			continue;
		device = pci_get_domain_bus_and_slot(0, 0, PCI_DEVFN(slot, 0));
		if (device) {
			pci_stop_and_remove_bus_device(device);
			pci_dev_put(device);
			pr_info("slot %u: its device is let go, as asked\n", slot);
		} else {
			pr_info("slot %u: asked to let go of a device it does not have\n", slot);
		}
		ejected |= BIT(slot);
	}
	if (ejected)
		writel(ejected, slots + VIRTAX_SLOTS_EJECTED);
	if (up || scan) {
		struct pci_bus *bus = pci_find_bus(0, 0);

		if (bus) {
			found(bus);
			if (up)
				pr_info("slots %#x came: bus 0 is scanned again\n", up);
			else
				pr_info("bus 0 is scanned again as the module loads\n");
		} else {
			pr_warn("slots %#x came, and the machine has no PCI bus 0 to find them on\n", up);
		}
	}
	pci_unlock_rescan_remove();
}

static DECLARE_WORK(plugging, plug);

static irqreturn_t notice(int irq, void *unused)
{
	bool carried = changed(&seen, virtax_guest_sequence(page));
	bool resumed = changed(&seen_resumes, virtax_guest_resumes(page));
	u64 now[VIRTAX_PROCESSORS / 64];
	bool regiven;

	if (slots && (readl(slots + VIRTAX_SLOTS_EVENTS) & VIRTAX_EVENT_SLOTS)) {
		atomic_or(readl(slots + VIRTAX_SLOTS_UP), &slots_up);
		atomic_or(readl(slots + VIRTAX_SLOTS_DOWN), &slots_down);
		schedule_work(&plugging);
	}
	virtax_guest_processors(page, now);
	regiven = memcmp(now, given, sizeof(now)) != 0;
	if (regiven) {
		memcpy(given, now, sizeof(now));
		atomic_inc(&regivens);
		mod_delayed_work(system_wq, &following, 0);
	}
	if (carried)
		take_randomness();
	if (carried || resumed)
		schedule_work(&restoring);
	/*
	 * The line is the module's alone: a notice that changed nothing (a vmm
	 * that tells the same set again) is still its own, never spurious, so
	 * that the kernel never disables the line and leaves carries unheard.
	 */
	return IRQ_HANDLED;
}

/* The slots' words, when the vmm gives them ("virtax,slots"), mapped. */
static void __iomem *of_slots(void)
{
	struct device_node *node = of_find_compatible_node(NULL, NULL, "virtax,slots");
	void __iomem *mapped;

	if (!node)
		return NULL;
	mapped = of_iomap(node, 0);
	of_node_put(node);
	if (!mapped)
		pr_warn("the machine's slots cannot be mapped: devices are plugged only while it is stopped\n");
	return mapped;
}

static int virtax_guest_probe(struct platform_device *device)
{
	struct resource *region;
	int irq, error;

	region = platform_get_resource(device, IORESOURCE_MEM, 0);
	if (!region || resource_size(region) < PAGE_SIZE)
		return -ENODEV;
	irq = platform_get_irq(device, 0);
	if (irq < 0)
		return irq;
	page = memremap(region->start, PAGE_SIZE, MEMREMAP_WB);
	if (!page)
		return -ENOMEM;
	if (!virtax_guest_ready(page)) {
		error = -ENODEV;
		goto unmap;
	}
	atomic64_set(&seen, virtax_guest_sequence(page));
	last_sequence = atomic64_read(&seen);
	atomic64_set(&seen_resumes, virtax_guest_resumes(page));
	last_resumes = atomic64_read(&seen_resumes);
	directory = kobject_create_and_add("virtax", kernel_kobj);
	if (!directory) {
		error = -ENOMEM;
		goto unmap;
	}
	error = sysfs_create_file(directory, &restored.attr);
	if (error)
		goto remove;
	virtax_guest_processors(page, given);
	followed = in_order();
	error = sysfs_create_file(directory, &processors.attr);
	if (error)
		goto remove;
	slots = of_slots();
	error = request_irq(irq, notice, 0, "virtax", NULL);
	if (error)
		goto unslot;
	/* Taken on processor 0, which runs alone after a carry until it rings. */
	irq_set_affinity(irq, cpumask_of(0));
	virtax_guest_know_resumes(page);
	start_reseeding(slots ? slots + VIRTAX_SLOTS_EVENTS : NULL);
	/* Said only once the slots are mapped and the notice taken. */
	/*
	 * Said, and then what the vmm may have told before the line was taken
	 * (a device plugged while no module said it takes them, as when one is
	 * unloaded and loaded again) is read once and bus 0 scanned once, so
	 * that such a device is found now and not at the next notice.
	 */
	if (slots) {
		virtax_guest_know_slots(page);
		atomic_or(readl(slots + VIRTAX_SLOTS_UP), &slots_up);
		atomic_or(readl(slots + VIRTAX_SLOTS_DOWN), &slots_down);
		atomic_set(&slots_scan, 1);
		schedule_work(&plugging);
	}
	pr_info("ready at sequence %llu%s\n", last_sequence,
		slots ? ", taking slots' notices" : ", with no slots (devices are plugged only while the machine is stopped)");
	mod_delayed_work(system_wq, &following, 0);
	return 0;
unslot:
	if (slots)
		iounmap(slots);
	slots = NULL;
remove:
	kobject_put(directory);
unmap:
	memunmap(page);
	return error;
}

static void virtax_guest_remove(struct platform_device *device)
{
	/*
	 * The vmm is told first that the slots are no longer followed, so that
	 * it refuses a plug in words rather than wait for a guest that will
	 * never let a device go.
	 */
	if (slots)
		virtax_guest_forget_slots(page);
	free_irq(platform_get_irq(device, 0), NULL);
	stop_reseeding();
	/*
	 * Nothing new comes once the line is freed; what came already is done,
	 * so that each device asked to go is let go and written back, and the
	 * vmm never waits out its patience for it.
	 */
	flush_work(&plugging);
	if (slots)
		iounmap(slots);
	slots = NULL;
	cancel_delayed_work_sync(&following);
	cancel_work_sync(&restoring);
	kobject_put(directory);
	memunmap(page);
}

static const struct of_device_id virtax_guest_ids[] = {
	{ .compatible = "virtax,comeback" },
	{}
};
MODULE_DEVICE_TABLE(of, virtax_guest_ids);

static struct platform_driver virtax_guest_driver = {
	.probe = virtax_guest_probe,
	.remove = virtax_guest_remove,
	.driver = {
		.name = "virtax",
		.of_match_table = virtax_guest_ids,
	},
};
module_platform_driver(virtax_guest_driver);
#endif
MODULE_LICENSE("GPL");
MODULE_DESCRIPTION("virtax in an oci machine: puts the clock and randomness right when the machine is carried on, then tells init; puts the clock right alone when it is resumed");
