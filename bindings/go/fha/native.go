package fha

/*
#cgo CFLAGS: -I${SRCDIR}/../../../src/sdk/c
#cgo LDFLAGS: -lfstore_c
#include "fstore_fha.h"
#include <stdlib.h>
#include <time.h>

// CLOCK_MONOTONIC can stop during host suspend. Use the native FHA clock.
static int64_t fha_boottime_ns(void) {
    struct timespec now;
    if (clock_gettime(CLOCK_BOOTTIME, &now)) return -1;
    return (int64_t)now.tv_sec * 1000000000 + now.tv_nsec;
}
void fha_set_callback(fstore_fha_options*);
*/
import "C"

import (
	"bytes"
	"errors"
	"fmt"
	"runtime"
	"runtime/cgo"
	"strings"
	"time"
	"unsafe"
)

type native struct {
	handle *C.fstore_fha
	user   cgo.Handle
}

const (
	bootstrap       = C.FSTORE_FHA_BOOTSTRAP
	campaign        = C.FSTORE_FHA_CAMPAIGN
	tick            = C.FSTORE_FHA_TICK
	stepDown        = C.FSTORE_FHA_STEP_DOWN
	checkpoint      = C.FSTORE_FHA_CHECKPOINT
	catchUp         = C.FSTORE_FHA_CATCH_UP
	refreshTopology = C.FSTORE_FHA_REFRESH_TOPOLOGY
)

func failure(e *C.fstore_error) error {
	var kind error
	switch e.category {
	case C.FSTORE_OK:
		return nil
	case C.FSTORE_INVALID:
		kind = ErrInvalid
	case C.FSTORE_BUSY:
		kind = ErrBusy
	case C.FSTORE_TRANSPORT:
		kind = ErrUnavailable
	case C.FSTORE_REMOTE:
		switch e.code {
		case C.FSTORE_FHA_NOT_LEADER:
			kind = ErrNotLeader
		case C.FSTORE_FHA_CONFLICT:
			kind = ErrConflict
		case C.FSTORE_FHA_NO_LEASE:
			kind = ErrNoLease
		case C.FSTORE_FHA_CORRUPT:
			kind = ErrCorrupt
		case C.FSTORE_FHA_FSM_ERROR:
			kind = ErrFSM
		}
	}
	msg := C.GoString(&e.message[0])
	if kind == nil {
		return fmt.Errorf("FHA internal failure: %s", msg)
	}
	return fmt.Errorf("%w: %s", kind, msg)
}

// The owner thread stays pinned through destruction, including recovery and
// all callbacks. C++ keeps an integer handle only, never a pointer into Go.
func newNative(o Options, fsm FSM) (*native, error) {
	var cfg C.fstore_fha_options
	cfg.version = C.FSTORE_FHA_ABI_VERSION
	cfg.size = C.uint32_t(C.sizeof_fstore_fha_options)
	if o.RPCTimeout < 0 || o.RPCTimeout > time.Minute || o.RPCTimeout%time.Millisecond != 0 {
		return nil, ErrInvalid
	}
	cfg.timeout_ms = C.uint32_t(o.RPCTimeout / time.Millisecond)
	if o.AutoElection {
		cfg.auto_elect = 1
	}
	names := append([]string{o.Group, o.NodeID}, o.Voters[:]...)
	for i, s := range names {
		if s == "" || len(s) > 128 || strings.IndexByte(s, 0) >= 0 {
			return nil, ErrInvalid
		}
		c := C.CString(s)
		defer C.free(unsafe.Pointer(c))
		switch i {
		case 0:
			cfg.group = c
		case 1:
			cfg.node_id = c
		default:
			cfg.voters[i-2] = c
		}
	}
	n := &native{user: cgo.NewHandle(fsm)}
	cfg.user = C.uintptr_t(n.user)
	C.fha_set_callback(&cfg)
	var e C.fstore_error
	var ptr *C.fstore_fha
	cfg.shard_id = C.uint32_t(o.ShardID)
	if o.Provision {
		cfg.provision = 1
	}
	if o.Master != "" {
		if strings.IndexByte(o.Master, 0) >= 0 {
			n.user.Delete()
			return nil, ErrInvalid
		}
		cfg.master = C.CString(o.Master)
		defer C.free(unsafe.Pointer(cfg.master))
	}
	if C.fstore_fha_open(&cfg, &ptr, &e) != 0 {
		n.user.Delete()
		return nil, failure(&e)
	}
	if _, ok := fsm.(StreamingFSM); ok {
		if C.fstore_fha_enable_streaming_restore(ptr, &e) != 0 {
			_ = C.fstore_fha_close(ptr, nil)
			n.user.Delete()
			return nil, failure(&e)
		}
	}
	n.handle = ptr
	return n, nil
}

func (n *native) members() ([5]string, error) {
	var out [5][128]C.char
	var e C.fstore_error
	if C.fstore_fha_members(n.handle, &out[0], &e) != 0 {
		return [5]string{}, failure(&e)
	}
	var res [5]string
	for i := 0; i < 5; i++ {
		res[i] = C.GoString(&out[i][0])
	}
	return res, nil
}

func (n *native) changeMember(mc MemberChange) error {
	var req C.fstore_fha_member_change
	if mc.ChangeID == "" || strings.IndexByte(mc.ChangeID, 0) >= 0 {
		return ErrInvalid
	}
	cid := C.CString(mc.ChangeID)
	defer C.free(unsafe.Pointer(cid))
	req.change_id = cid
	req.epoch = C.uint64_t(mc.Epoch)
	req.excluded_mask = C.uint32_t(mc.ExcludedMask)
	if mc.NewRoot != "" {
		if strings.IndexByte(mc.NewRoot, 0) >= 0 {
			return ErrInvalid
		}
		nr := C.CString(mc.NewRoot)
		defer C.free(unsafe.Pointer(nr))
		req.new_root = nr
	}
	if mc.ManifestID != "" {
		if strings.IndexByte(mc.ManifestID, 0) >= 0 {
			return ErrInvalid
		}
		mid := C.CString(mc.ManifestID)
		defer C.free(unsafe.Pointer(mid))
		req.manifest_id = mid
	}
	for i, v := range mc.NewVoters {
		if v == "" || len(v) > 128 || strings.IndexByte(v, 0) >= 0 {
			return ErrInvalid
		}
		cv := C.CString(v)
		defer C.free(unsafe.Pointer(cv))
		req.new_voters[i] = cv
	}
	var e C.fstore_error
	if C.fstore_fha_change_member(n.handle, &req, &e) != 0 {
		return failure(&e)
	}
	return nil
}

func (n *native) close() error {
	var e C.fstore_error
	if C.fstore_fha_close(n.handle, &e) != 0 {
		return failure(&e)
	}
	n.user.Delete()
	return nil
}

func (n *native) control(op int) error {
	var e C.fstore_error
	C.fstore_fha_control(n.handle, C.uint32_t(op), &e)
	return failure(&e)
}

func bootTimeNS() int64 { return int64(C.fha_boottime_ns()) }

func (n *native) window() *leaseWindow {
	var w C.fstore_fha_window
	if C.fstore_fha_read_window(n.handle, &w) != 1 {
		return nil
	}
	return &leaseWindow{Term{uint64(w.term.config_epoch), uint64(w.term.slot)}, int64(w.sent_ns), int64(w.deadline_ns)}
}

func (n *native) status() (Status, error) {
	var s C.fstore_fha_status
	var e C.fstore_error
	if C.fstore_fha_inspect(n.handle, &s, &e) != 0 {
		return Status{}, failure(&e)
	}
	return Status{Leader: s.leader != 0, Readable: s.readable != 0, ConfigEpoch: uint64(s.config_epoch), Slot: uint64(s.slot),
		LastLSN: uint64(s.last_lsn), AppliedLSN: uint64(s.applied_lsn), CheckpointLSN: uint64(s.checkpoint_lsn)}, nil
}

func (n *native) checkTerm(expected Term) error {
	var e C.fstore_error
	var term C.fstore_fha_term
	if C.fstore_fha_read_begin(n.handle, &term, &e) != 0 {
		return failure(&e)
	}
	if expected != (Term{uint64(term.config_epoch), uint64(term.slot)}) {
		return ErrConflict
	}
	return nil
}

func (n *native) read(fn func() ([]byte, error)) (data []byte, err error) {
	var e C.fstore_error
	var term C.fstore_fha_term
	if C.fstore_fha_read_begin(n.handle, &term, &e) != 0 {
		return nil, failure(&e)
	}
	returned := false
	defer func() {
		if v := recover(); !returned || v != nil {
			data = nil
			err = fmt.Errorf("%w: read panic: %v", ErrFSM, v)
		}
	}()
	data, err = fn()
	returned = true
	if err != nil {
		return nil, err
	}
	data = bytes.Clone(data)
	if C.fstore_fha_read_end(n.handle, term, &e) != 0 {
		return nil, failure(&e)
	}
	return data, nil
}

func view(data []byte) C.fstore_bytes {
	return C.fstore_bytes{data: unsafe.Pointer(unsafe.SliceData(data)), size: C.size_t(len(data))}
}
func (n *native) submit(cmd []byte) (uint64, error) {
	var e C.fstore_error
	var id C.uint64_t
	C.fstore_fha_submit(n.handle, view(cmd), &id, &e)
	runtime.KeepAlive(cmd)
	return uint64(id), failure(&e)
}
func (n *native) poll() (uint64, Result) {
	var r C.fstore_fha_result
	var e C.fstore_error
	if C.fstore_fha_poll(n.handle, 1, &r, &e) != 1 {
		return 0, Result{Err: failure(&e)}
	}
	return uint64(r.id), Result{LSN: uint64(r.lsn), Err: failure(&r.error)}
}

//export goFHAEvent
func goFHAEvent(id C.uintptr_t, event C.uint32_t, lsn C.uint64_t, input C.fstore_bytes, image *C.fstore_fha_image, out *C.fstore_error) (rc C.int) {
	var err error
	// Go 1.20 recover() returns nil on panic(nil). Never let that acknowledge
	// a command whose Apply failed to return.
	returned := false
	defer func() {
		if v := recover(); !returned || v != nil {
			err = fmt.Errorf("FSM panic: %v", v)
		}
		if err != nil {
			dst := unsafe.Slice((*byte)(unsafe.Pointer(&out.message[0])), len(out.message))
			copy(dst[:len(dst)-1], err.Error())
			rc = 1
		}
	}()
	fsm := cgo.Handle(id).Value().(FSM)
	data := func() []byte { return C.GoBytes(input.data, C.int(input.size)) }
	switch event {
	case C.FSTORE_FHA_VALIDATE:
		if v, ok := fsm.(Validator); ok {
			err = v.Validate(data())
		}
	case C.FSTORE_FHA_APPLY:
		err = fsm.Apply(uint64(lsn), data())
	case C.FSTORE_FHA_RESTORE:
		err = fsm.Restore(uint64(lsn), data())
	case C.FSTORE_FHA_RESTORE_BEGIN:
		if sf, ok := fsm.(StreamingFSM); ok {
			err = sf.RestoreBegin(uint64(lsn), uint64(input.size))
		} else {
			err = errors.New("streaming restore requires StreamingFSM")
		}
	case C.FSTORE_FHA_RESTORE_CHUNK:
		if sf, ok := fsm.(StreamingFSM); ok {
			err = sf.RestoreChunk(uint64(lsn), data())
		} else {
			err = errors.New("streaming restore requires StreamingFSM")
		}
	case C.FSTORE_FHA_RESTORE_END:
		if sf, ok := fsm.(StreamingFSM); ok {
			err = sf.RestoreEnd(uint64(lsn))
		} else {
			err = errors.New("streaming restore requires StreamingFSM")
		}
	case C.FSTORE_FHA_SNAPSHOT:
		if sf, ok := fsm.(StreamingFSM); ok {
			err = sf.SnapshotTo(uint64(lsn), func(chunk []byte) error {
				if len(chunk) == 0 {
					return nil
				}
				rc := C.fstore_fha_image_append(image, view(chunk))
				runtime.KeepAlive(chunk)
				if rc != 0 {
					return errors.New("FHA streaming snapshot append failed")
				}
				return nil
			})
		} else {
			var snapshot []byte
			snapshot, err = fsm.Snapshot(uint64(lsn))
			if err == nil && C.fstore_fha_image_append(image, view(snapshot)) != 0 {
				err = errors.New("FHA snapshot copy failed or exceeded 64 MiB")
			}
			runtime.KeepAlive(snapshot)
		}
	default:
		err = errors.New("unknown FHA callback")
	}
	returned = true
	return 0
}
