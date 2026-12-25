package metrics

import (
	"sync/atomic"
	"time"
)

// Tracker tracks rolling ingress/egress bandwidth and active room/player counts lock-free.
type Tracker struct {
	bytesOutTotal atomic.Uint64
	bytesInTotal  atomic.Uint64
	windowOut     atomic.Uint64
	windowIn      atomic.Uint64
	lastEgressBPS atomic.Uint64
	lastIngressBPS atomic.Uint64
	activeRooms   atomic.Int64
	activePlayers atomic.Int64
	budgetKBps    uint64
	downshifted   atomic.Bool
	stopCh        chan struct{}
}

func NewTracker(budgetKBps uint64) *Tracker {
	if budgetKBps == 0 {
		budgetKBps = 1800
	}
	t := &Tracker{
		budgetKBps: budgetKBps,
		stopCh:     make(chan struct{}),
	}
	go t.loop()
	return t
}

func (t *Tracker) Stop() {
	select {
	case <-t.stopCh:
	default:
		close(t.stopCh)
	}
}

func (t *Tracker) loop() {
	tk := time.NewTicker(time.Second)
	defer tk.Stop()
	for {
		select {
		case <-t.stopCh:
			return
		case <-tk.C:
			out := t.windowOut.Swap(0)
			in := t.windowIn.Swap(0)
			t.lastEgressBPS.Store(out)
			t.lastIngressBPS.Store(in)
			budgetBPS := t.budgetKBps * 1024
			// Hysteresis: downshift at 80%, recover at 60%
			if out >= (budgetBPS*80)/100 {
				t.downshifted.Store(true)
			} else if out <= (budgetBPS*60)/100 {
				t.downshifted.Store(false)
			}
		}
	}
}

func (t *Tracker) AddOut(n int) {
	if n <= 0 {
		return
	}
	u := uint64(n)
	t.bytesOutTotal.Add(u)
	t.windowOut.Add(u)
}

func (t *Tracker) AddIn(n int) {
	if n <= 0 {
		return
	}
	u := uint64(n)
	t.bytesInTotal.Add(u)
	t.windowIn.Add(u)
}

func (t *Tracker) SetCounts(rooms, players int) {
	t.activeRooms.Store(int64(rooms))
	t.activePlayers.Store(int64(players))
}

func (t *Tracker) IsDownshifted() bool {
	return t.downshifted.Load()
}

type Snapshot struct {
	ActiveRooms    int64   `json:"active_rooms"`
	ActivePlayers  int64   `json:"active_players"`
	EgressKBps     float64 `json:"egress_kbps"`
	IngressKBps    float64 `json:"ingress_kbps"`
	EgressPerPlayerKBps float64 `json:"egress_per_player_kbps"`
	TotalOutMB     float64 `json:"total_out_mb"`
	TotalInMB      float64 `json:"total_in_mb"`
	BudgetKBps     uint64  `json:"budget_kbps"`
	TickDownshifted bool   `json:"tick_downshifted"`
}

func (t *Tracker) Stats() Snapshot {
	out := t.lastEgressBPS.Load()
	in := t.lastIngressBPS.Load()
	players := t.activePlayers.Load()
	perPlayer := 0.0
	if players > 0 {
		perPlayer = (float64(out) / 1024.0) / float64(players)
	}
	return Snapshot{
		ActiveRooms:         t.activeRooms.Load(),
		ActivePlayers:       players,
		EgressKBps:          float64(out) / 1024.0,
		IngressKBps:         float64(in) / 1024.0,
		EgressPerPlayerKBps: perPlayer,
		TotalOutMB:          float64(t.bytesOutTotal.Load()) / (1024.0 * 1024.0),
		TotalInMB:           float64(t.bytesInTotal.Load()) / (1024.0 * 1024.0),
		BudgetKBps:          t.budgetKBps,
		TickDownshifted:     t.downshifted.Load(),
	}
}
