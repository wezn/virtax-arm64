// A pretend virtio_gpu monitor for display_test.py, loaded with LD_PRELOAD.
//
// It hides /dev/dri of this host from the program and from Mesa, whose software renderer
// would otherwise probe it. The card /virtual/card0 is a memory file with the few KMS
// calls which display.c makes. DISPLAY_KMS_LOG names a file which receives one line for
// each mode set and page flip, with the hash of what the monitor would show.
//
// DISPLAY_KMS_FAULT: unplugged, late, small, headless, busy, stuck, silent, stale
// DISPLAY_KMS_NODE: kernel driver of a pretend /dev/dri/renderD128
#define _GNU_SOURCE
#include <drm/drm.h>
#include <drm/drm_fourcc.h>
#include <drm/drm_mode.h>

#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <stdarg.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <unistd.h>

enum { Width = 1280, Height = 720, Pitch = Width * 4 + 256, Size = (Pitch * Height + 65535) & ~65535 };
enum { Connector = 31, Encoder = 32, Crtc = 33, FirstBuffer = 40 };

static int card = -1, node = -1, buffers, probes, shown;
static bool pending;
static FILE *output;

#define REAL(name) ((__typeof__(&name))dlsym(RTLD_NEXT, #name))

static bool fault(const char *name) {
  const char *want = getenv("DISPLAY_KMS_FAULT");
  return want && !strcmp(want, name);
}

static int refuse(int error) {
  errno = error;
  return -1;
}

static bool hidden(const char *path) { return path && !strncmp(path, "/dev/dri", 8); }

// Returns -2 for an ordinary path.
static int divert(const char *path) {
  if (path && !strcmp(path, "/virtual/card0")) {
    const char *log = getenv("DISPLAY_KMS_LOG");
    card = memfd_create("card0", MFD_CLOEXEC);
    if (card < 0 || ftruncate(card, 8 * (off_t)Size))
      abort();
    output = log ? fopen(log, "w") : NULL;
    return card;
  }
  if (!hidden(path))
    return -2;
  if (!strcmp(path, "/dev/dri/renderD128") && getenv("DISPLAY_KMS_NODE"))
    return node = memfd_create("renderD128", MFD_CLOEXEC);
  return refuse(ENOENT);
}

#define OPEN(name)                                                                                 \
  int name(const char *path, int flags, ...) {                                                     \
    va_list args;                                                                                  \
    va_start(args, flags);                                                                         \
    const mode_t mode = flags & (O_CREAT | O_TMPFILE) ? va_arg(args, mode_t) : 0;                  \
    va_end(args);                                                                                  \
    const int fd = divert(path);                                                                   \
    return fd == -2 ? REAL(name)(path, flags, mode) : fd;                                          \
  }
OPEN(open)
OPEN(open64)

#define OPENAT(name)                                                                               \
  int name(int at, const char *path, int flags, ...) {                                             \
    va_list args;                                                                                  \
    va_start(args, flags);                                                                         \
    const mode_t mode = flags & (O_CREAT | O_TMPFILE) ? va_arg(args, mode_t) : 0;                  \
    va_end(args);                                                                                  \
    const int fd = divert(path);                                                                   \
    return fd == -2 ? REAL(name)(at, path, flags, mode) : fd;                                      \
  }
OPENAT(openat)
OPENAT(openat64)

// The hash of the PPM file which "check" writes, so that both can be compared.
static uint64_t look(int buffer) {
  const uint8_t *all = mmap(NULL, Size, PROT_READ, MAP_SHARED, card, (off_t)(buffer - FirstBuffer) * Size);
  const char head[] = "P6\n1280 720\n255\n";
  uint64_t hash = 0xcbf29ce484222325;
  if (all == MAP_FAILED)
    abort();
  for (const char *p = head; *p; ++p)
    hash = (hash ^ (uint8_t)*p) * 0x100000001b3;
  for (int y = 0; y < Height; ++y)
    for (int x = 0; x < Width; ++x)
      for (int i = 2; i >= 0; --i)
        hash = (hash ^ all[y * Pitch + x * 4 + i]) * 0x100000001b3;
  munmap((void *)all, Size);
  return hash;
}

static void record(const char *what, int buffer) {
  shown = buffer;
  if (output)
    fprintf(output, "%s %d %016llx\n", what, buffer, (unsigned long long)look(buffer)), fflush(output);
}

static struct drm_mode_modeinfo mode(int width, int height, uint32_t type) {
  struct drm_mode_modeinfo made = {.hdisplay = (uint16_t)width, .vdisplay = (uint16_t)height, .vrefresh = 60, .type = type};
  snprintf(made.name, sizeof(made.name), "%dx%d", width, height);
  return made;
}

static int version(const char *name, struct drm_version *to) {
  if (to->name_len)
    strncpy(to->name, name, to->name_len);
  to->name_len = strlen(name);
  return 0;
}

static bool known(uint32_t buffer) { return buffer >= FirstBuffer && buffer < (uint32_t)(FirstBuffer + buffers); }

static int answer(unsigned long request, void *data) {
  switch (request) {
  case DRM_IOCTL_VERSION:
    return version("virtio_gpu", data);
  case DRM_IOCTL_MODE_GETRESOURCES: {
    struct drm_mode_card_res *all = data;
    if (fault("headless"))
      return refuse(EOPNOTSUPP);
    if (all->count_connectors)
      *(uint32_t *)(uintptr_t)all->connector_id_ptr = Connector;
    if (all->count_crtcs)
      *(uint32_t *)(uintptr_t)all->crtc_id_ptr = Crtc;
    all->count_connectors = all->count_crtcs = all->count_encoders = 1;
    return 0;
  }
  case DRM_IOCTL_MODE_GETCONNECTOR: {
    struct drm_mode_get_connector *one = data;
    const struct drm_mode_modeinfo modes[] = {mode(1024, 768, DRM_MODE_TYPE_PREFERRED), mode(Width, Height, 0)};
    if (one->connector_id != Connector)
      return refuse(ENOENT);
    ++probes;
    one->connection = fault("unplugged") || (fault("late") && probes < 4) ? 2 : 1;
    const uint32_t count = one->connection == 2 ? 0 : fault("small") ? 1 : 2;
    if (one->count_modes >= count)
      memcpy((void *)(uintptr_t)one->modes_ptr, modes, count * sizeof(*modes));
    if (one->count_encoders)
      *(uint32_t *)(uintptr_t)one->encoders_ptr = Encoder;
    one->count_modes = count;
    one->count_encoders = 1;
    return 0;
  }
  case DRM_IOCTL_MODE_GETENCODER:
    ((struct drm_mode_get_encoder *)data)->possible_crtcs = 1;
    return 0;
  case DRM_IOCTL_MODE_CREATE_DUMB: {
    struct drm_mode_create_dumb *make = data;
    if (make->width != Width || make->height != Height || make->bpp != 32 || buffers == 8)
      return refuse(EINVAL);
    make->handle = (uint32_t)++buffers;
    make->pitch = Pitch; // wider than a row, as a driver may choose
    make->size = Size;
    return 0;
  }
  case DRM_IOCTL_MODE_MAP_DUMB: {
    struct drm_mode_map_dumb *map = data;
    map->offset = (uint64_t)(map->handle - 1) * Size;
    return 0;
  }
  case DRM_IOCTL_MODE_ADDFB2: {
    struct drm_mode_fb_cmd2 *add = data;
    if (add->pixel_format != DRM_FORMAT_XRGB8888 || add->pitches[0] != Pitch || add->width != Width || add->height != Height)
      return refuse(EINVAL);
    add->fb_id = FirstBuffer + add->handles[0] - 1;
    return 0;
  }
  case DRM_IOCTL_MODE_SETCRTC: {
    const struct drm_mode_crtc *set = data;
    if (fault("busy"))
      return refuse(EACCES);
    if (set->crtc_id != Crtc || !known(set->fb_id) || !set->mode_valid || set->mode.hdisplay != Width ||
        set->mode.vdisplay != Height || set->count_connectors != 1 ||
        *(const uint32_t *)(uintptr_t)set->set_connectors_ptr != Connector)
      return refuse(EINVAL);
    record("mode", (int)set->fb_id);
    return 0;
  }
  case DRM_IOCTL_MODE_PAGE_FLIP: {
    const struct drm_mode_crtc_page_flip *next = data;
    if (pending)
      return refuse(EBUSY);
    if (next->crtc_id != Crtc || !known(next->fb_id) || next->flags != DRM_MODE_PAGE_FLIP_EVENT || !shown)
      return refuse(EINVAL);
    pending = true;
    record("flip", (int)next->fb_id);
    if (fault("stale")) { // someone draws into the buffer on the monitor
      const uint8_t byte = 0x5a;
      if (pwrite(card, &byte, 1, (off_t)(next->fb_id - FirstBuffer) * Size) != 1)
        abort();
    }
    return 0;
  }
  }
  return refuse(ENOTTY);
}

int ioctl(int fd, unsigned long request, ...) {
  va_list args;
  va_start(args, request);
  void *data = va_arg(args, void *);
  va_end(args);
  if (fd >= 0 && fd == card)
    return answer(request, data);
  if (fd >= 0 && fd == node)
    return request == DRM_IOCTL_VERSION ? version(getenv("DISPLAY_KMS_NODE"), data) : refuse(ENOTTY);
  return REAL(ioctl)(fd, request, data);
}

#include <poll.h>
// GCC believes that poll only writes to its list.
#pragma GCC diagnostic ignored "-Wmaybe-uninitialized"
int poll(struct pollfd *list, nfds_t count, int timeout) {
  if (count == 1 && card >= 0 && list->fd == card) {
    list->revents = pending && !fault("stuck") ? POLLIN : 0;
    if (!list->revents)
      usleep(1000); // a tenth of a second would only slow the test down
    return list->revents != 0;
  }
  return REAL(poll)(list, count, timeout);
}

ssize_t read(int fd, void *data, size_t size) {
  if (fd < 0 || fd != card)
    return REAL(read)(fd, data, size);
  struct drm_event_vblank event = {.base = {DRM_EVENT_FLIP_COMPLETE, sizeof(event)}, .crtc_id = Crtc};
  if (!pending || size < sizeof(event) || fault("silent"))
    return refuse(EAGAIN);
  pending = false;
  memcpy(data, &event, sizeof(event));
  return sizeof(event);
}

// A program built with _FORTIFY_SOURCE may call these instead.
ssize_t __read_chk(int fd, void *data, size_t size, size_t room) { return size > room ? refuse(EINVAL) : read(fd, data, size); }
int __poll_chk(struct pollfd *list, nfds_t count, int timeout, size_t room) {
  return count * sizeof(*list) > room ? refuse(EINVAL) : poll(list, count, timeout);
}
