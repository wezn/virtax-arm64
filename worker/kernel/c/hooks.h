#ifndef VIRTAX_HOOKS_H
#define VIRTAX_HOOKS_H

/*
 * For the Zig's unit only (zig.c), before the Zig's own declarations: built
 * without the test hooks (VIRTAX_MODULE_TEST_HOOKS), the hooks of the
 * put-away file's reads and slots, of written()'s streaks and of write()
 * are these empty inline functions, so that the compiler drops every call
 * the Zig makes to them. Built with them, they are away.c's and control.c's,
 * as c/virtax.h declares them.
 */
#ifndef VIRTAX_TEST_HOOKS
#include <linux/types.h>

static inline void virtax_away_hold_read(void)
{
}

static inline void virtax_away_hold_judged(void)
{
}

static inline void virtax_away_hold_listed(void)
{
}

static inline u32 virtax_away_steered(void)
{
	return 0;
}

static inline void virtax_hold_written_taken(void)
{
}

static inline void virtax_hold_written_protected(void)
{
}

static inline void virtax_hold_write(void)
{
}

static inline u64 virtax_names_as_loaded_anew(void)
{
	return 0;
}

static inline void virtax_hold_freeze_protect(void)
{
}

static inline void virtax_hold_freeze_faults(void)
{
}

static inline void virtax_hold_merge_gathering(void)
{
}

static inline void virtax_hold_merge_gathered(void)
{
}

static inline void virtax_hold_copied(void)
{
}

static inline void virtax_hold_looked(void)
{
}
#endif

#endif
