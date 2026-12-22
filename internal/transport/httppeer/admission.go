// Package httppeer implements VerityDB's bounded HTTP/1.1 peer RPC transport
// over fixed routes (/peer/v1/rpc and /peer/v1/snapshot-chunk) using VDBRPC01 v1 binary frames.
package httppeer

import (
	"fmt"
	"net"
	"sync"
	"sync/atomic"
)

type limitListener struct {
	net.Listener
	maxConns  int64
	active    atomic.Int64
	peak      atomic.Int64
	rejected  atomic.Uint64
	closedErr error
}

func newLimitListener(inner net.Listener, maxConns int) *limitListener {
	return &limitListener{
		Listener: inner,
		maxConns: int64(maxConns),
	}
}

func (l *limitListener) Accept() (net.Conn, error) {
	for {
		c, err := l.Listener.Accept()
		if err != nil {
			return nil, err
		}
		if l.tryAcquireConn() {
			return &trackedConn{Conn: c, listener: l}, nil
		}
		l.rejected.Add(1)
		_ = c.Close()
	}
}

func (l *limitListener) tryAcquireConn() bool {
	for {
		cur := l.active.Load()
		if cur >= l.maxConns {
			return false
		}
		if l.active.CompareAndSwap(cur, cur+1) {
			updateMax(&l.peak, cur+1)
			return true
		}
	}
}

func (l *limitListener) releaseConn() {
	l.active.Add(-1)
}

type trackedConn struct {
	net.Conn
	listener *limitListener
	once     sync.Once
}

func (c *trackedConn) Close() error {
	err := c.Conn.Close()
	c.once.Do(c.listener.releaseConn)
	return err
}

func updateMax(target *atomic.Int64, val int64) {
	for {
		cur := target.Load()
		if val <= cur {
			return
		}
		if target.CompareAndSwap(cur, val) {
			return
		}
	}
}

// admissionPool enforces bounded concurrency slots (normal, control reserve, snapshot)
// and a global weighted admitted-byte budget before buffers allocate.
type admissionPool struct {
	mu sync.Mutex

	normalUsed     int
	normalCap      int
	controlUsed    int
	controlCap     int
	snapshotUsed   int
	snapshotCap    int
	admittedBytes  int64
	maxBytes       int64
	peakInflightIn int64
	peakBytes      int64

	admittedTotal   atomic.Uint64
	rejectedTotal   atomic.Uint64
	overloadedTotal atomic.Uint64
	mismatchTotal   atomic.Uint64
	byMethodMu      sync.Mutex
	byMethod        map[string]uint64
}

func newAdmissionPool(maxPeerReq, controlReserve, maxSnapSlots, maxPeerBytes int) *admissionPool {
	normalCap := maxPeerReq - controlReserve
	if normalCap < 1 {
		normalCap = 1
	}
	return &admissionPool{
		normalCap:   normalCap,
		controlCap:  controlReserve,
		snapshotCap: maxSnapSlots,
		maxBytes:    int64(maxPeerBytes),
		byMethod:    make(map[string]uint64),
	}
}

type slotKind uint8

const (
	slotNormal slotKind = iota + 1
	slotControlReserve
	slotSnapshot
)

const SmallControlMaxFrameBytes = 4096

func (p *admissionPool) tryAcquireOrdinary(declaredLen int64, frameCap int) (slotKind, int64, bool) {
	needBytes := declaredLen
	if needBytes <= 0 {
		needBytes = int64(frameCap)
	}
	if needBytes > int64(frameCap) {
		p.overloadedTotal.Add(1)
		return 0, 0, false
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	if p.admittedBytes+needBytes > p.maxBytes {
		p.overloadedTotal.Add(1)
		return 0, 0, false
	}
	var chosen slotKind
	if p.normalUsed < p.normalCap {
		chosen = slotNormal
		p.normalUsed++
	} else if declaredLen > 0 && declaredLen <= SmallControlMaxFrameBytes && p.controlUsed < p.controlCap {
		chosen = slotControlReserve
		p.controlUsed++
	} else {
		p.overloadedTotal.Add(1)
		return 0, 0, false
	}
	p.admittedBytes += needBytes
	p.recordAdmitLocked()
	return chosen, needBytes, true
}

func (p *admissionPool) tryAcquireSnapshot(declaredLen int64, frameCap int) (slotKind, int64, bool) {
	needBytes := declaredLen
	if needBytes <= 0 {
		needBytes = int64(frameCap)
	}
	if needBytes > int64(frameCap) {
		p.overloadedTotal.Add(1)
		return 0, 0, false
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	if p.admittedBytes+needBytes > p.maxBytes || p.snapshotUsed >= p.snapshotCap {
		p.overloadedTotal.Add(1)
		return 0, 0, false
	}
	p.snapshotUsed++
	p.admittedBytes += needBytes
	p.recordAdmitLocked()
	return slotSnapshot, needBytes, true
}

func (p *admissionPool) recordAdmitLocked() {
	totalSlots := int64(p.normalUsed + p.controlUsed + p.snapshotUsed)
	if totalSlots > p.peakInflightIn {
		p.peakInflightIn = totalSlots
	}
	if p.admittedBytes > p.peakBytes {
		p.peakBytes = p.admittedBytes
	}
	p.admittedTotal.Add(1)
}

func (p *admissionPool) release(kind slotKind, reservedBytes int64) {
	p.mu.Lock()
	defer p.mu.Unlock()

	switch kind {
	case slotNormal:
		if p.normalUsed > 0 {
			p.normalUsed--
		}
	case slotControlReserve:
		if p.controlUsed > 0 {
			p.controlUsed--
		}
	case slotSnapshot:
		if p.snapshotUsed > 0 {
			p.snapshotUsed--
		}
	default:
		panic(fmt.Sprintf("unknown admission slot kind %d", kind))
	}
	p.admittedBytes -= reservedBytes
	if p.admittedBytes < 0 {
		p.admittedBytes = 0
	}
}

func (p *admissionPool) inflightAndBytes() (inflight, peakInflight, admittedBytes, peakBytes int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return int64(p.normalUsed + p.controlUsed + p.snapshotUsed), p.peakInflightIn, p.admittedBytes, p.peakBytes
}

func (p *admissionPool) countMethod(name string) {
	p.byMethodMu.Lock()
	defer p.byMethodMu.Unlock()
	p.byMethod[name]++
}

func (p *admissionPool) copyByMethod() map[string]uint64 {
	p.byMethodMu.Lock()
	defer p.byMethodMu.Unlock()
	out := make(map[string]uint64, len(p.byMethod))
	for k, v := range p.byMethod {
		out[k] = v
	}
	return out
}
