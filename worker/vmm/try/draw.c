// Draws 8 random bytes again and again on one processor, and keeps the
// first ones drawn after the machine's generation id changed: what a machine
// carried on from a point draws first. On SIGUSR1 it writes them, one a line.
#define _GNU_SOURCE
#include <fcntl.h>
#include <sched.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/random.h>
#include <unistd.h>

/* The generation id's page, where the vmm puts it: after the comeback page on
 * x86-64, the second page of memory on arm64, out of the kernel's memory there
 * (read() of /dev/mem refuses it, a mapping does not). */
#ifdef __aarch64__
#define GENERATION 0x80001000UL
#else
#define GENERATION 0xd1000UL
#endif
#define KEPT 256

static int cpu;
static unsigned long seqs[KEPT], values[KEPT];
static volatile int kept;

static void dump(int signal)
{
	char line[80];
	(void)signal;
	for (int i = 0; i < kept; i++) {
		int length = snprintf(line, sizeof(line), "virtax-draw %d %lu %016lx\n", cpu, seqs[i], values[i]);
		if (write(1, line, length) < 0)
			return;
	}
	int length = snprintf(line, sizeof(line), "virtax-draw-end %d %d\n", cpu, kept);
	if (write(1, line, length) < 0)
		return;
}

int main(int argc, char **argv)
{
	cpu_set_t on;
	unsigned char first[16], now[16];
	unsigned long seq = 0, value;
	int memory;
	volatile unsigned char *generation;

	cpu = argc > 1 ? atoi(argv[1]) : 0;
	CPU_ZERO(&on);
	CPU_SET(cpu, &on);
	if (sched_setaffinity(0, sizeof(on), &on) != 0)
		return 1;
	memory = open("/dev/mem", O_RDONLY | O_SYNC);
	if (memory < 0)
		return 2;
	generation = mmap(NULL, 4096, PROT_READ, MAP_SHARED, memory, GENERATION);
	if (generation == MAP_FAILED)
		return 3;
	memcpy(first, (const void *)generation, sizeof(first));
	signal(SIGUSR1, dump);
	for (;;) {
		memcpy(now, (const void *)generation, sizeof(now));
		if (getrandom(&value, sizeof(value), 0) != sizeof(value))
			continue;
		seq++;
		if (kept < KEPT && memcmp(now, first, sizeof(first)) != 0) {
			seqs[kept] = seq;
			values[kept] = value;
			kept++;
		}
	}
}
