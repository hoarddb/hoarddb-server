package harness

// The seeded schedule runner.
//
// Determinism statement: a re-run with the same seed reproduces the schedule and every
// client's operation stream; it does not reproduce the interleaving, which real TLS, timers
// and Raft decide. The schedule's String() in a failing log is what a bug report pastes, and
// ScheduleFromLog rebuilds the schedule from the log's first line alone. One rand.Rand seeded
// with the seed builds the steps, with no map iteration anywhere; client i draws from its own
// rand.Rand seeded with seed*1000+i. Neither the wall clock nor the global source is read
// while a schedule or a client stream is drawn.
//
// The mix keeps a majority of the voters out of harm at every instant: the nodes that are
// killed, stalled or cut off never exceed (n-1)/2. A run that took a majority away would make
// every verdict trivially "lapsed"; that scenario belongs to the failure tables' rows B4 and
// A4, not to a random walk.

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/transport"
)

// StepKind names one fault a schedule applies.
type StepKind uint8

// The kinds of schedule step. StepAddNode is reserved: a node added during writes (fault
// tables C3 and C4) is not built, so no schedule draws it yet and Run refuses a schedule
// that holds one.
const (
	StepKill StepKind = iota + 1
	StepRestart
	StepPartition
	StepHeal
	StepStall
	StepUnstall
	StepFailDisk
	StepSlowDisk
	StepDelayChannel
	StepDropReplies
	StepBlockOneWay
	StepAddNode
	// The compound steps of the wide schedule (fault-schedule-a). Each runs on a calm cluster
	// and leaves it calm: every member killed and reopened together, every member restarted in
	// turn, and a restart followed at once by DDL through the restarted member.
	StepRestartAll
	StepRollingRestart
	StepRestartDDL
	// StepStop stops one member the way SIGTERM does: it drains its copies before it exits. It is drawn
	// only by a schedule built with Stops, so no other seed changes.
	StepStop
)

// Step is one scheduled fault. At is the offset from the start of the run. Nodes names the
// subject: the node of a kill, restart, stall, unstall or disk fault; the minority side of a
// partition; or the (from, to) pair of a channel fault or a one-way cut. D is the added latency
// of a delay or a slow disk; it is zero for the other kinds.
type Step struct {
	At    time.Duration
	Kind  StepKind
	Nodes []string
	Ch    transport.Channel
	D     time.Duration
	// Graceful says a rolling restart stops each member the way SIGTERM does (a leader hands
	// over first) instead of killing it.
	Graceful bool
}

// Schedule is a reproducible list of faults and the shape of the clients that run beside it.
// Profile is the timing profile the cluster runs at: it sets the spacing of the steps and how
// long a timed fault stays on.
type Schedule struct {
	Seed     int64
	N        int
	Clients  int
	Duration time.Duration
	Profile  Profile
	Steps    []Step
	// RF is the replication factor the run creates its database with: 0 means the default (2).
	// Wide marks a schedule from NewWideSchedule, whose layout (N and RF) the seed drew.
	RF   int
	Wide bool
	// Stops adds StepStop to the draw (NewStopSchedule, NewWideStopSchedule).
	Stops bool
	// LiveStoreKills makes a kill step leave the node's store as a kill -9 does (Cluster.TryKillKeepingLiveStore);
	// a store that does not hold still for the copy is killed the ordinary way. The draw is not changed.
	LiveStoreKills bool
	// Kills, when set, receives what the kill steps did.
	Kills *KillCounts
}

// KillCounts is how a run's kill steps ended: with the store as a kill -9 leaves it, or the ordinary clean close.
type KillCounts struct {
	LiveStore, Clean atomic.Int32
}

// ReplicationFactor is the factor the schedule's database is created with.
func (s Schedule) ReplicationFactor() int {
	if s.RF == 0 {
		return 2
	}
	return s.RF
}

// Mix weights, out of 100: kill 25, restart 20, partition and heal 25 (15 two-way, 10
// one-way), stall and unstall 10, delay and drop-replies 10, fail-disk and slow-disk 10.
const (
	weightKill      = 25
	weightRestart   = 20
	weightPartition = 15
	weightOneWay    = 10
	weightStall     = 5
	weightUnstall   = 5
	weightDelay     = 5
	weightDropReply = 5
	weightFailDisk  = 5
	weightSlowDisk  = 5
	// The wide schedule's compound steps; a lone ring draws only restart-all among them, at a
	// weight that makes it the usual step, because a lone member has nothing else to restart.
	weightRestartAll     = 8
	weightRollingRestart = 8
	weightRestartDDL     = 8
	weightLoneRestart    = 30
	idsPerClient         = 6
	operationTimeout     = 10 * time.Second
	// scheduleSettle is how long the checks after a run keep re-reading, and so how long the
	// loss set lets a write stay on its owner alone while every member is active.
	scheduleSettle = 20 * time.Second
)

// Hold is how long a timed fault (a delay, dropped replies, a failed or slow disk) stays on,
// and the longest a partition may last: twice the profile's detection time.
func (s Schedule) Hold() time.Duration { return 2 * s.Profile.Detection() }

func nodeName(i int) string { return "n" + strconv.Itoa(i+1) }

// timedChannels are the channels a delay or a dropped-reply fault may sit on.
var timedChannels = []transport.Channel{transport.ChannelData, transport.ChannelControl, transport.ChannelRaft}
var replyChannels = []transport.Channel{transport.ChannelData, transport.ChannelControl}

// maxDown is how many nodes may be out of service at once: a minority.
func maxDown(n int) int { return (n - 1) / 2 }

// generator is the model of the cluster the schedule is drawn against, advanced step by step.
type generator struct {
	n         int
	killed    []bool
	stalled   []bool
	cutOff    []bool
	healAt    time.Duration
	cutActive bool
	diskUntil []time.Duration
	hold      time.Duration
	// since is when a node went out of service by kill or stall (-1 while it is in service);
	// limit is how long it may stay out: a third of dead_ms, because a member that stays down
	// past dead_ms is declared dead and needs replace-node, which a random walk must not reach.
	since []time.Duration
	limit time.Duration
	// stallID is the node whose unstall is due at unstallAt, or -1: one stall at a time, and
	// never longer than half a detection time, because a node stalled for longer is committed
	// down and is not returned to active when it resumes (a finding).
	stallID   int
	unstallAt time.Duration
	// wide adds the compound steps to the options.
	wide bool
	// stops adds the clean stop to the options.
	stops bool
}

func newGenerator(n int, hold, limit time.Duration) *generator {
	g := &generator{n: n, killed: make([]bool, n), stalled: make([]bool, n), cutOff: make([]bool, n), diskUntil: make([]time.Duration, n), hold: hold, since: make([]time.Duration, n), limit: limit, stallID: -1}
	for i := range g.since {
		g.since[i] = -1
	}
	return g
}

func (g *generator) down() int {
	count := 0
	for i := 0; i < g.n; i++ {
		if g.killed[i] || g.stalled[i] || g.cutOff[i] {
			count++
		}
	}
	return count
}

func (g *generator) anyStalled() bool { return slices.Contains(g.stalled, true) }

// calm says nothing is out of service, cut, stalled or disk-faulted: the only moment a compound
// step is drawn, so each starts from and returns to a whole cluster.
func (g *generator) calm() bool {
	return g.down() == 0 && !g.cutActive && g.stallID < 0 && !slices.ContainsFunc(g.diskUntil, func(until time.Duration) bool { return until > 0 })
}

// pick returns the nodes for which ok holds, in index order.
func (g *generator) pick(ok func(i int) bool) []int {
	var out []int
	for i := 0; i < g.n; i++ {
		if ok(i) {
			out = append(out, i)
		}
	}
	return out
}

// room says one more node can go out of service without the minority being exceeded.
func (g *generator) room(i int) bool {
	if g.killed[i] || g.stalled[i] || g.cutOff[i] {
		return true
	}
	return g.down()+1 <= maxDown(g.n)
}

type option struct {
	weight int
	build  func(rng *rand.Rand, at time.Duration) Step
}

// options lists the steps that are possible now, in a fixed order, each with its weight.
// remaining is how many steps are still to be drawn, so a cut always has room for its heal.
func (g *generator) options(remaining int, now time.Duration) []option {
	var out []option
	if forced := g.overdue(now); forced != nil {
		return forced
	}
	notKilled := g.pick(func(i int) bool { return !g.killed[i] })
	killable := g.pick(func(i int) bool { return !g.killed[i] && g.room(i) })
	// A stalled node is never killed: Node.Close waits for goroutines the stall holds, so the
	// kill would hang the run (a finding about the harness).
	killNow := g.pick(func(i int) bool { return !g.killed[i] && !g.stalled[i] && g.room(i) })
	if len(killNow) > 0 {
		out = append(out, option{weightKill, func(rng *rand.Rand, at time.Duration) Step {
			i := killNow[rng.Intn(len(killNow))]
			g.killed[i] = true
			g.since[i] = at
			return Step{At: at, Kind: StepKill, Nodes: []string{nodeName(i)}}
		}})
		// A member that is cut off is not stopped: the cut, the stop and the heal would keep it away
		// longer than dead_ms, and the cluster commits such a member dead for good (only replace-node
		// admits it again), so the run would wait for a rejoin that is not coming.
		stopNow := g.pick(func(i int) bool { return !g.cutOff[i] && !g.killed[i] && !g.stalled[i] && g.room(i) })
		if g.stops && len(stopNow) > 0 {
			out = append(out, option{weightKill, func(rng *rand.Rand, at time.Duration) Step {
				i := stopNow[rng.Intn(len(stopNow))]
				g.killed[i] = true
				g.since[i] = at
				return Step{At: at, Kind: StepStop, Nodes: []string{nodeName(i)}}
			}})
		}
	}
	if !g.cutActive && !g.anyStalled() {
		restartable := g.pick(func(i int) bool { return g.killed[i] && g.diskUntil[i] <= 0 })
		if len(restartable) > 0 {
			out = append(out, option{weightRestart, func(rng *rand.Rand, at time.Duration) Step {
				i := restartable[rng.Intn(len(restartable))]
				g.killed[i] = false
				g.since[i] = -1
				return Step{At: at, Kind: StepRestart, Nodes: []string{nodeName(i)}}
			}})
		}
	}
	if !g.cutActive && remaining >= 2 {
		isolable := g.pick(func(i int) bool { return !g.killed[i] && !g.stalled[i] && g.room(i) })
		if len(isolable) > 0 {
			out = append(out, option{weightPartition, func(rng *rand.Rand, at time.Duration) Step {
				size := 1 + rng.Intn(max(1, maxDown(g.n)-g.down()))
				var minority []string
				for len(minority) < size && len(isolable) > 0 {
					j := rng.Intn(len(isolable))
					i := isolable[j]
					isolable = slices.Delete(isolable, j, j+1)
					if !g.room(i) {
						continue
					}
					g.cutOff[i] = true
					minority = append(minority, nodeName(i))
				}
				g.arm(at, rng)
				return Step{At: at, Kind: StepPartition, Nodes: minority}
			}})
		}
		observers := g.pick(func(i int) bool { return !g.killed[i] && !g.stalled[i] })
		if len(observers) >= 2 && len(killable) > 0 {
			out = append(out, option{weightOneWay, func(rng *rand.Rand, at time.Duration) Step {
				to := killable[rng.Intn(len(killable))]
				from := observers[rng.Intn(len(observers))]
				if from == to {
					from = observers[(slices.Index(observers, from)+1)%len(observers)]
				}
				g.cutOff[to] = true
				g.arm(at, rng)
				return Step{At: at, Kind: StepBlockOneWay, Nodes: []string{nodeName(from), nodeName(to)}}
			}})
		}
	}
	stallable := g.pick(func(i int) bool { return !g.killed[i] && !g.stalled[i] && g.room(i) })
	if len(stallable) > 0 && g.stallID < 0 && remaining >= 2 {
		out = append(out, option{weightStall + weightUnstall, func(rng *rand.Rand, at time.Duration) Step {
			i := stallable[rng.Intn(len(stallable))]
			g.stalled[i] = true
			g.stallID = i
			g.unstallAt = at + g.hold/4
			return Step{At: at, Kind: StepStall, Nodes: []string{nodeName(i)}}
		}})
	}
	if len(notKilled) >= 2 {
		pair := func(rng *rand.Rand) (string, string) {
			from := rng.Intn(len(notKilled))
			to := rng.Intn(len(notKilled) - 1)
			if to >= from {
				to++
			}
			return nodeName(notKilled[from]), nodeName(notKilled[to])
		}
		out = append(out, option{weightDelay, func(rng *rand.Rand, at time.Duration) Step {
			from, to := pair(rng)
			ch := timedChannels[rng.Intn(len(timedChannels))]
			return Step{At: at, Kind: StepDelayChannel, Nodes: []string{from, to}, Ch: ch, D: time.Duration(2+rng.Intn(19)) * 10 * time.Millisecond}
		}})
		out = append(out, option{weightDropReply, func(rng *rand.Rand, at time.Duration) Step {
			from, to := pair(rng)
			ch := replyChannels[rng.Intn(len(replyChannels))]
			return Step{At: at, Kind: StepDropReplies, Nodes: []string{from, to}, Ch: ch}
		}})
	}
	if len(notKilled) > 0 {
		out = append(out, option{weightFailDisk, func(rng *rand.Rand, at time.Duration) Step {
			i := notKilled[rng.Intn(len(notKilled))]
			g.diskUntil[i] = at + g.hold
			return Step{At: at, Kind: StepFailDisk, Nodes: []string{nodeName(i)}}
		}})
		out = append(out, option{weightSlowDisk, func(rng *rand.Rand, at time.Duration) Step {
			i := notKilled[rng.Intn(len(notKilled))]
			g.diskUntil[i] = at + g.hold
			return Step{At: at, Kind: StepSlowDisk, Nodes: []string{nodeName(i)}, D: time.Duration(2+rng.Intn(29)) * 10 * time.Millisecond}
		}})
	}
	if g.wide && g.calm() {
		out = append(out, g.compoundOptions()...)
	}
	return out
}

// compoundOptions are the wide schedule's steps. A lone member can be restarted and given DDL
// but not restarted in turn: that is the same step as restarting it.
func (g *generator) compoundOptions() []option {
	everyone := make([]string, g.n)
	for i := range everyone {
		everyone[i] = nodeName(i)
	}
	restartAllWeight := weightRestartAll
	if g.n == 1 {
		restartAllWeight = weightLoneRestart
	}
	out := []option{{restartAllWeight, func(_ *rand.Rand, at time.Duration) Step {
		return Step{At: at, Kind: StepRestartAll, Nodes: slices.Clone(everyone)}
	}}}
	if g.n > 1 {
		out = append(out, option{weightRollingRestart, func(rng *rand.Rand, at time.Duration) Step {
			order := slices.Clone(everyone)
			rng.Shuffle(len(order), func(i, j int) { order[i], order[j] = order[j], order[i] })
			return Step{At: at, Kind: StepRollingRestart, Nodes: order, Graceful: rng.Intn(2) == 0}
		}})
	}
	return append(out, option{weightRestartDDL, func(rng *rand.Rand, at time.Duration) Step {
		return Step{At: at, Kind: StepRestartDDL, Nodes: []string{everyone[rng.Intn(len(everyone))]}}
	}})
}

// overdue is the only step possible when a node has been killed for longer than
// limit: restart it. It is nil when nothing is overdue or nothing can be done yet (a cut or a
// stall is waiting for its end).
func (g *generator) overdue(now time.Duration) []option {
	for i := 0; i < g.n; i++ {
		if g.since[i] < 0 || now-g.since[i] < g.limit {
			continue
		}
		switch {
		case g.killed[i] && !g.cutActive && !g.anyStalled() && g.diskUntil[i] <= 0:
			return []option{{weightRestart, func(_ *rand.Rand, at time.Duration) Step {
				g.killed[i] = false
				g.since[i] = -1
				return Step{At: at, Kind: StepRestart, Nodes: []string{nodeName(i)}}
			}}}
		}
	}
	return nil
}

// arm schedules the heal of a cut that starts at at: between one and two detection times
// later, never more.
func (g *generator) arm(at time.Duration, rng *rand.Rand) {
	g.cutActive = true
	third := g.hold / 4
	g.healAt = at + g.hold/2 + time.Duration(rng.Int63n(int64(third*2/time.Millisecond)+1))*time.Millisecond
}

func (g *generator) heal() {
	g.cutActive = false
	clear(g.cutOff)
}

// expire forgets disk faults that are over by at.
func (g *generator) expire(at time.Duration) {
	for i := range g.diskUntil {
		if g.diskUntil[i] > 0 && g.diskUntil[i] <= at {
			g.diskUntil[i] = 0
		}
	}
}

// NewSchedule draws a schedule of the given number of steps (heals included) for n nodes and
// the stated number of clients. The same arguments always give the same schedule.
func NewSchedule(seed int64, n, clients, steps int, profile Profile) Schedule {
	return buildSchedule(rand.New(rand.NewSource(seed)), Schedule{Seed: seed, N: n, Clients: clients, Profile: profile}, steps)
}

// NewStopSchedule is NewSchedule with the clean stop in the mix: a member stopped the way SIGTERM stops
// it drains its copies first. The run's cluster must set Options.StopDrain, or a stop drains nothing and
// is the kill it replaces.
func NewStopSchedule(seed int64, n, clients, steps int, profile Profile) Schedule {
	return buildSchedule(rand.New(rand.NewSource(seed)), Schedule{Seed: seed, N: n, Clients: clients, Profile: profile, Stops: true}, steps)
}

// NewWideSchedule is NewSchedule for the wide schedule: the seed draws the layout (three nodes
// at RF 2, three at RF 1, or one at RF 1) and the compound steps join the mix.
func NewWideSchedule(seed int64, clients, steps int, profile Profile) Schedule {
	return newWideSchedule(seed, clients, steps, profile, false)
}

// NewWideStopSchedule is NewWideSchedule with the clean stop in the mix.
func NewWideStopSchedule(seed int64, clients, steps int, profile Profile) Schedule {
	return newWideSchedule(seed, clients, steps, profile, true)
}

func newWideSchedule(seed int64, clients, steps int, profile Profile, stops bool) Schedule {
	rng := rand.New(rand.NewSource(seed))
	s := Schedule{Seed: seed, N: 3, RF: 2, Clients: clients, Profile: profile, Wide: true, Stops: stops}
	switch roll := rng.Intn(10); {
	case roll < 5:
	case roll < 8:
		s.RF = 1
	default:
		s.N, s.RF = 1, 1
	}
	return buildSchedule(rng, s, steps)
}

func buildSchedule(rng *rand.Rand, s Schedule, steps int) Schedule {
	n, profile := s.N, s.Profile
	hold := s.Hold()
	limit := time.Duration(profile["dead_ms"]) * time.Millisecond / 3
	g := newGenerator(n, hold, limit)
	g.wide = s.Wide
	g.stops = s.Stops
	detection := profile.Detection()
	var cursor time.Duration
	for len(s.Steps) < steps {
		gap := detection/2 + time.Duration(rng.Int63n(int64(detection*3/2/time.Millisecond)+1))*time.Millisecond
		next := cursor + gap
		pending := 0
		if g.cutActive {
			pending++
		}
		if g.stallID >= 0 {
			pending++
		}
		// The end of a cut or a stall comes before whatever else is drawn once it is due, and
		// always has room: a new fault is drawn only while two steps remain beyond the pending ones.
		endsCut := g.cutActive && (g.stallID < 0 || g.healAt <= g.unstallAt)
		due := g.healAt
		if !endsCut {
			due = g.unstallAt
		}
		if pending > 0 && (due <= next || steps-len(s.Steps) == pending) {
			cursor = max(due, cursor)
			if endsCut {
				s.Steps = append(s.Steps, Step{At: cursor, Kind: StepHeal})
				g.heal()
			} else {
				s.Steps = append(s.Steps, Step{At: cursor, Kind: StepUnstall, Nodes: []string{nodeName(g.stallID)}})
				g.stalled[g.stallID] = false
				g.stallID = -1
			}
			continue
		}
		cursor = next
		g.expire(cursor)
		options := g.options(steps-len(s.Steps)-pending, cursor)
		if len(options) == 0 {
			// Only possible below three nodes, where nothing may go out of service: a slow
			// disk on the first node keeps the schedule moving.
			s.Steps = append(s.Steps, Step{At: cursor, Kind: StepSlowDisk, Nodes: []string{nodeName(0)}, D: 20 * time.Millisecond})
			g.diskUntil[0] = cursor + hold
			continue
		}
		total := 0
		for _, o := range options {
			total += o.weight
		}
		roll := rng.Intn(total)
		for _, o := range options {
			if roll < o.weight {
				s.Steps = append(s.Steps, o.build(rng, cursor))
				break
			}
			roll -= o.weight
		}
	}
	s.Duration = cursor + 2*hold
	// The settle restarts a node still killed when the schedule ends. The limit above was checked
	// only as a step was drawn, so the run-in could keep a node down well past it, and a slow
	// reopen then carried the member past dead_ms into dead, which only replace-node leaves
	// (BUG-1095). End the run-in when the longest-killed node reaches its limit.
	for i, since := range g.since {
		if g.killed[i] {
			s.Duration = min(s.Duration, max(cursor, since+limit))
		}
	}
	return s
}

var kindWords = map[StepKind]string{
	StepKill: "kill", StepRestart: "restart", StepPartition: "partition", StepHeal: "heal", StepStall: "stall",
	StepUnstall: "unstall", StepFailDisk: "fail-disk", StepSlowDisk: "slow-disk", StepDelayChannel: "delay",
	StepDropReplies: "drop-replies", StepBlockOneWay: "block-oneway", StepAddNode: "add-node",
	StepRestartAll: "restart-all", StepRollingRestart: "rolling-restart", StepRestartDDL: "restart-ddl", StepStop: "stop",
}

// String is the step as one line, the form the ledger records as a fault.
func (st Step) String() string {
	word := kindWords[st.Kind]
	switch st.Kind {
	case StepDelayChannel:
		return fmt.Sprintf("%s %s->%s %s +%s", word, st.Nodes[0], st.Nodes[1], st.Ch, st.D)
	case StepDropReplies:
		return fmt.Sprintf("%s %s->%s %s", word, st.Nodes[0], st.Nodes[1], st.Ch)
	case StepBlockOneWay:
		return fmt.Sprintf("%s %s->%s", word, st.Nodes[0], st.Nodes[1])
	case StepSlowDisk:
		return fmt.Sprintf("%s %s +%s", word, st.Nodes[0], st.D)
	case StepHeal:
		return word
	case StepRollingRestart:
		if st.Graceful {
			return word + " " + strings.Join(st.Nodes, ",") + " graceful"
		}
		return word + " " + strings.Join(st.Nodes, ",") + " kill"
	default:
		return word + " " + strings.Join(st.Nodes, ",")
	}
}

// Header is the first line of the schedule's log: everything NewSchedule needs besides the
// steps, so ScheduleFromLog can rebuild the schedule from a pasted log.
func (s Schedule) Header() string {
	keys := make([]string, 0, len(s.Profile))
	for key := range s.Profile {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	pairs := make([]string, len(keys))
	for i, key := range keys {
		pairs[i] = key + ":" + strconv.FormatInt(s.Profile[key], 10)
	}
	header := fmt.Sprintf("fault schedule seed=%d nodes=%d clients=%d steps=%d profile=%s", s.Seed, s.N, s.Clients, len(s.Steps), strings.Join(pairs, ","))
	if s.Wide {
		header += fmt.Sprintf(" rf=%d wide=1", s.RF)
	}
	if s.Stops {
		header += " stops=1"
	}
	return header
}

// String is one line per step, in the order they run.
func (s Schedule) String() string {
	var out strings.Builder
	for i, st := range s.Steps {
		fmt.Fprintf(&out, "step %02d at %-7s %s\n", i+1, st.At, st)
	}
	return out.String()
}

var headerPattern = regexp.MustCompile(`fault schedule seed=(-?\d+) nodes=(\d+) clients=(\d+) steps=(\d+) profile=(\S+)( rf=\d+ wide=1)?( stops=1)?`)

// ScheduleFromLog rebuilds the schedule a failing log printed, from its header line alone.
func ScheduleFromLog(log string) (Schedule, error) {
	m := headerPattern.FindStringSubmatch(log)
	if m == nil {
		return Schedule{}, fmt.Errorf("no line like %q in the log; paste the line that starts 'fault schedule seed=' from the failing run", "fault schedule seed=7 nodes=3 clients=2 steps=14 profile=...")
	}
	seed, _ := strconv.ParseInt(m[1], 10, 64)
	n, _ := strconv.Atoi(m[2])
	clients, _ := strconv.Atoi(m[3])
	steps, _ := strconv.Atoi(m[4])
	profile := Profile{}
	for _, pair := range strings.Split(m[5], ",") {
		key, text, found := strings.Cut(pair, ":")
		millis, err := strconv.ParseInt(text, 10, 64)
		if !found || err != nil {
			return Schedule{}, fmt.Errorf("the profile %q in the log header is not key:number pairs: %w", m[5], err)
		}
		profile[key] = millis
	}
	switch {
	case m[6] != "" && m[7] != "":
		return NewWideStopSchedule(seed, clients, steps, profile), nil
	case m[6] != "":
		return NewWideSchedule(seed, clients, steps, profile), nil
	case m[7] != "":
		return NewStopSchedule(seed, n, clients, steps, profile), nil
	}
	return NewSchedule(seed, n, clients, steps, profile), nil
}

// ClientOp is one operation of a client's stream. Owner and Slot pick the document id (a write
// always uses the client's own ids); Via is reduced modulo the nodes that are eligible when
// the operation runs.
type ClientOp struct {
	Write       bool
	Owner, Slot int
	Via         int
	Pause       time.Duration
}

// ClientStream is the operation stream of one client.
type ClientStream struct {
	rng     *rand.Rand
	clients int
}

// ClientStream returns the stream of client i (0-based), seeded with seed*1000+i.
func (s Schedule) ClientStream(i int) *ClientStream {
	return &ClientStream{rng: rand.New(rand.NewSource(s.Seed*1000 + int64(i))), clients: s.Clients}
}

// Next draws the next operation.
func (cs *ClientStream) Next() ClientOp {
	op := ClientOp{
		Write: cs.rng.Intn(10) < 7,
		Owner: cs.rng.Intn(cs.clients),
		Slot:  cs.rng.Intn(idsPerClient),
		Via:   cs.rng.Intn(1 << 16),
		Pause: time.Duration(5+cs.rng.Intn(26)) * time.Millisecond,
	}
	return op
}

func docID(owner, slot int) string { return fmt.Sprintf("c%d-%d", owner+1, slot) }

// span is a window in which a partition separated the minority from the rest.
type span struct {
	start, end time.Time
	minority   []string
}

type killRecord struct {
	node string
	at   time.Time
}

type timedUndo struct {
	due  time.Duration
	what string
	do   func()
}

// runner is the state of one Run.
type runner struct {
	t *testing.T
	c *Cluster
	l *Ledger
	s Schedule

	audit *Audit
	// watch records the members the cluster committed down during the run.
	watch *MemberWatch

	mu         sync.Mutex
	stepsDone  int
	lastFault  string
	unavail    map[string]bool
	spans      []span
	kills      []killRecord
	undos      []timedUndo
	start      time.Time
	killedNow  map[string]bool
	stalledNow map[string]bool
	// ddls are the DDL the wide schedule's restart-ddl steps had acknowledged; ddlTried numbers
	// the buckets they create, acknowledged or not.
	ddls     []ddlRecord
	ddlTried int
}

// eligible lists the nodes a client may use as its entry: running and not stalled.
func (r *runner) eligible() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []string
	for i := 0; i < r.s.N; i++ {
		if id := nodeName(i); !r.unavail[id] {
			out = append(out, id)
		}
	}
	return out
}

func (r *runner) setAvailable(id string, ok bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.unavail[id] = !ok
}

// client runs one client's stream until stop is set. One goroutine, one client name, and the
// client writes only ids it owns, which is what the ledger's record-order checks need.
func (r *runner) client(i int, stop *atomic.Bool, wg *sync.WaitGroup) {
	defer wg.Done()
	name := fmt.Sprintf("c%d", i+1)
	stream := r.s.ClientStream(i)
	for !stop.Load() {
		op := stream.Next()
		time.Sleep(op.Pause)
		entries := r.eligible()
		if len(entries) == 0 {
			continue
		}
		via := entries[op.Via%len(entries)]
		ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
		if op.Write {
			// A refusal is recorded by the ledger; the next write of the id carries a higher seq.
			_, _ = r.l.Write(ctx, r.c, via, name, docID(i, op.Slot))
		} else {
			_, _ = r.l.Read(ctx, r.c, via, name, docID(op.Owner, op.Slot))
		}
		cancel()
	}
}

// stepWords says where the schedule is, for an audit failure to name: how many steps have been
// applied and the last one, because the step a write was acknowledged in is what a bug report needs.
func (r *runner) stepWords() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stepsDone == 0 {
		return "before the first step"
	}
	return fmt.Sprintf("step %d of %d, after %s", r.stepsDone, len(r.s.Steps), r.lastFault)
}

// auditClient writes unique keys through the ring server entry until stop is set. It is a client
// of its own, with its own stream, so adding it did not change what the ledger's clients draw.
func (r *runner) auditClient(stop *atomic.Bool, wg *sync.WaitGroup) {
	defer wg.Done()
	stream := rand.New(rand.NewSource(r.s.Seed*1000 + 999))
	for !stop.Load() {
		pause := time.Duration(5+stream.Intn(26)) * time.Millisecond
		via := stream.Intn(1 << 16)
		<-time.After(pause)
		entries := r.eligible()
		if len(entries) == 0 {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
		// A refusal is not an acknowledgement and is not audited; the audit counts them and
		// reports the number, and fails when nothing at all was acknowledged.
		_, _ = r.audit.Write(ctx, r.c, entries[via%len(entries)], r.stepWords())
		cancel()
	}
}

// liftDue lifts every timed fault whose hold has run out. The step loop lifts a fault between
// two steps; a step that waits for the cluster (a restart, a heal) calls this while it waits,
// so a timed fault never stays on longer than its hold because the step after it was slow.
// Like the step loop it runs on the test's goroutine only.
func (r *runner) liftDue() {
	for len(r.undos) > 0 && time.Since(r.start) >= r.undos[0].due {
		undo := r.undos[0]
		r.undos = r.undos[1:]
		r.l.Fault(undo.what)
		undo.do()
	}
}

func (r *runner) later(st Step, what string, do func()) {
	r.undos = append(r.undos, timedUndo{due: st.At + r.s.Hold(), what: what, do: do})
	sort.SliceStable(r.undos, func(a, b int) bool { return r.undos[a].due < r.undos[b].due })
}

// kill stops id for a kill step: with its live store kept when the schedule asks and the store holds still.
func (r *runner) kill(id string) {
	if r.s.LiveStoreKills {
		err := r.c.TryKillKeepingLiveStore(id)
		if err == nil {
			if r.s.Kills != nil {
				r.s.Kills.LiveStore.Add(1)
			}
			return
		}
		if errors.Is(err, ErrLiveCopyOutdated) {
			// The node is already killed, with the clean store its close wrote.
			if r.s.Kills != nil {
				r.s.Kills.Clean.Add(1)
			}
			return
		}
		r.t.Logf("%v; the kill closes the node cleanly", err)
	}
	r.c.Kill(id)
	if r.s.Kills != nil {
		r.s.Kills.Clean.Add(1)
	}
}

// apply performs one step against the cluster and records it as a fault.
func (r *runner) apply(st Step) {
	r.t.Helper()
	switch st.Kind {
	case StepKill, StepStall, StepStop:
		r.l.FaultStopping(st.String(), st.Nodes[0])
	case StepFailDisk:
		r.l.DiskFailed(st.String(), st.Nodes[0])
	default:
		r.l.Fault(st.String())
	}
	r.mu.Lock()
	r.stepsDone++
	r.lastFault = st.String()
	r.mu.Unlock()
	r.t.Logf("apply %s", st)
	switch st.Kind {
	case StepKill:
		id := st.Nodes[0]
		r.setAvailable(id, false)
		r.mu.Lock()
		r.kills = append(r.kills, killRecord{node: id, at: time.Now()})
		r.killedNow[id] = true
		r.mu.Unlock()
		r.kill(id)
	case StepStop:
		r.stopMember(st.Nodes[0], true)
	case StepRestart:
		id := st.Nodes[0]
		// The restart waits for every running node to hold a lease. A timed fault still on can
		// deny one of them its lease for as long as it lasts (a follower whose control replies
		// from the leader are dropped or delayed past the quorum bound), so the wait lifts the
		// faults whose hold runs out while it waits (BUG-0995).
		r.c.restartWhile(id, r.liftDue)
		r.mu.Lock()
		delete(r.killedNow, id)
		r.mu.Unlock()
		r.setAvailable(id, true)
		r.awaitActive(st.String())
		r.l.Note(r.c, "after "+st.String())
	case StepPartition:
		var rest []string
		for i := 0; i < r.s.N; i++ {
			if id := nodeName(i); !slices.Contains(st.Nodes, id) {
				rest = append(rest, id)
			}
		}
		r.mu.Lock()
		r.spans = append(r.spans, span{start: time.Now(), minority: slices.Clone(st.Nodes)})
		r.mu.Unlock()
		r.c.Partition(slices.Clone(st.Nodes), rest)
	case StepHeal:
		r.closeSpans()
		r.c.Heal()
		r.awaitActive("heal")
		r.l.Note(r.c, "after heal")
	case StepStall:
		id := st.Nodes[0]
		r.setAvailable(id, false)
		r.mu.Lock()
		r.stalledNow[id] = true
		r.mu.Unlock()
		r.c.Stall(id, true)
	case StepUnstall:
		id := st.Nodes[0]
		r.c.Stall(id, false)
		r.mu.Lock()
		delete(r.stalledNow, id)
		r.mu.Unlock()
		r.setAvailable(id, true)
	case StepFailDisk:
		id := st.Nodes[0]
		r.c.FailDisk(id, true)
		r.later(st, "undo fail-disk "+id, func() {
			r.c.FailDisk(id, false)
			r.l.DiskRestored("disk of "+id+" restored", id)
		})
	case StepSlowDisk:
		id := st.Nodes[0]
		r.c.SlowDisk(id, st.D)
		r.later(st, "undo slow-disk "+id, func() { r.c.SlowDisk(id, 0) })
	case StepDelayChannel:
		from, to := st.Nodes[0], st.Nodes[1]
		r.c.DelayChannel(from, to, st.Ch, st.D)
		r.later(st, "undo delay "+from+"->"+to, func() { r.c.DelayChannel(from, to, st.Ch, 0) })
	case StepDropReplies:
		from, to := st.Nodes[0], st.Nodes[1]
		r.c.DropReplies(from, to, st.Ch, true)
		r.later(st, "undo drop-replies "+from+"->"+to, func() { r.c.DropReplies(from, to, st.Ch, false) })
	case StepBlockOneWay:
		r.c.BlockOneWay(st.Nodes[0], st.Nodes[1], true)
	case StepRestartAll, StepRollingRestart, StepRestartDDL:
		r.applyCompound(st)
	default:
		r.t.Fatalf("fault schedule: step kind %d (%s) is not implemented; StepAddNode waits for the seeding-completion slices", st.Kind, kindWords[st.Kind])
	}
}

func (r *runner) closeSpans() {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := time.Now()
	for i := range r.spans {
		if r.spans[i].end.IsZero() {
			r.spans[i].end = now
		}
	}
}

// settle lifts every fault still on so the cluster can reach quiescence: heal, unstall, undo
// the timed faults, restart what is killed.
func (r *runner) settle() {
	r.t.Helper()
	r.l.Fault("settle: heal, unstall, clear timed faults, restart the killed")
	r.closeSpans()
	r.c.Heal()
	for _, undo := range r.undos {
		undo.do()
	}
	r.undos = nil
	for i := 0; i < r.s.N; i++ {
		id := nodeName(i)
		r.mu.Lock()
		stalled := r.stalledNow[id]
		killed := r.killedNow[id]
		delete(r.stalledNow, id)
		delete(r.killedNow, id)
		r.mu.Unlock()
		if stalled {
			r.c.Stall(id, false)
		}
		if killed {
			r.c.Restart(id)
		}
		r.setAvailable(id, true)
	}
	r.c.AwaitConverged(30 * time.Second)
	r.c.AwaitLeases(30 * time.Second)
	r.awaitActive("settling")
}

// awaitActive waits up to 30 s for every node that should be in service to be committed active
// again, and activates the ones that are down the way an operator does (Node.Activate on the
// leader). A cluster without Options.JoinerActivation never returns a member to active by itself,
// and the tables that bring a node back do the same (bug0746_tail_test.go); the schedules turn it on
// (scheduleClusterOptions), so this is the backstop for a member whose own ask is still held. The next fault must not land on a
// cluster that has not finished recovering from the last. A member that stays down is a
// finding, reported as a test error with the members' states, every running node's own view of
// them and the last refusal.
func (r *runner) awaitActive(after string) {
	r.t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	var refusal error
	for {
		report, down, ok := r.memberReport()
		if ok {
			return
		}
		if time.Now().After(deadline) {
			r.l.Fault("finding: members not active 30s after " + after)
			r.t.Errorf("finding: 30s after %s the members are %s and activating %v was refused: %v; %s (seed %d)", after, report, down, refusal, r.memberViews(), r.s.Seed)
			return
		}
		r.liftDue()
		for _, id := range r.c.Running() {
			// A stalled ex-leader still says it leads; its refusal says nothing about the cluster.
			if r.stalled(id) || !r.c.Node(id).IsLeader() {
				continue
			}
			for _, member := range down {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				if err := r.c.Node(id).Activate(ctx, member); err != nil {
					refusal = err
				}
				cancel()
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// stalled says whether a schedule step has id stalled now.
func (r *runner) stalled(id string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.stalledNow[id]
}

// memberViews is every running node's own member list, so that a finding shows from the log
// which nodes disagreed with the one the report was read from.
func (r *runner) memberViews() string {
	var views []string
	for _, id := range r.c.Running() {
		node := r.c.Node(id)
		var words []string
		for _, member := range node.State().Members {
			words = append(words, member.ID+"="+member.State.String())
		}
		views = append(views, fmt.Sprintf("view of %s (leader=%t stalled=%t): %s", id, node.IsLeader(), r.stalled(id), strings.Join(words, " ")))
	}
	return strings.Join(views, "; ")
}

// memberReport is every member's committed state as the first running node that is not stalled
// sees it, the members that should be in service and are down, and whether none is. A stalled
// node hears nothing, so its list is as old as the stall; it is read only when every running
// node is stalled.
func (r *runner) memberReport() (string, []string, bool) {
	running := r.c.Running()
	if len(running) == 0 {
		return "no node is running", nil, false
	}
	viewer := running[0]
	if i := slices.IndexFunc(running, func(id string) bool { return !r.stalled(id) }); i >= 0 {
		viewer = running[i]
	}
	members := r.c.Node(viewer).State().Members
	r.mu.Lock()
	defer r.mu.Unlock()
	words := make([]string, len(members))
	var down []string
	for i, member := range members {
		words[i] = member.ID + "=" + member.State.String()
		if member.State != cluster.MemberActive && !r.killedNow[member.ID] && !r.stalledNow[member.ID] {
			down = append(down, member.ID)
		}
	}
	return strings.Join(words, " "), down, len(down) == 0
}

// lossSet computes the declared loss set from what the clients were acknowledged and the
// faults that were in force: the latest ack of an id is excused when it came through a node
// on the minority side of a partition in force at the ack, or when the owner that ordered it
// was committed down afterwards with fewer than a majority of the copies confirmed, before its
// copy could have caught up, and the ring's wait for that owner could not keep the write
// (MemberWatch.LostWithADownOwner). Everything else must be readable: a kill alone excuses
// nothing, and neither does a down commit the owner returned from inside dead_ms.
func (r *runner) lossSet(acks []Ack) map[string]string {
	latest := map[string]Ack{}
	for _, ack := range acks {
		latest[ack.ID] = ack
	}
	lost := map[string]string{}
	r.mu.Lock()
	defer r.mu.Unlock()
	for id, ack := range latest {
		for _, p := range r.spans {
			if ack.At.Before(p.start) || (!p.end.IsZero() && ack.At.After(p.end)) {
				continue
			}
			if slices.Contains(p.minority, ack.Via) || slices.Contains(p.minority, ack.ServedBy) {
				lost[id] = fmt.Sprintf("acked via %s (served by %s) while %v was cut off from the majority", ack.Via, ack.ServedBy, p.minority)
				break
			}
		}
		if _, done := lost[id]; done {
			continue
		}
		if !heldByItsOwnerAlone(ack) {
			continue
		}
		// The loss follows the commit, not the fault: a pair opens without a copy only once
		// that copy is committed down, and at once only when the opening copy was never away. An owner the schedule killed and restarted inside
		// failover_ms never is, so its short acks are in its log and must be served;
		// one committed down with its process running is excused all the same (BUG-1001).
		if reason, excused := r.watch.lostWithADownOwner(ack, r.s.Profile, scheduleSettle); excused {
			lost[id] = reason
		}
	}
	return lost
}

// killedNotDown lists the kills that no down commit of the same node followed before that node
// was killed again or the run ended: restarts fast enough that the cluster never failed the
// node over.
func (r *runner) killedNotDown() []killRecord {
	r.mu.Lock()
	defer r.mu.Unlock()
	downs := r.watch.Downs()
	var kept []killRecord
	for i, kill := range r.kills {
		followed := slices.ContainsFunc(downs, func(down MemberDown) bool {
			if down.Node != kill.node || down.At.Before(kill.at) {
				return false
			}
			again := slices.IndexFunc(r.kills[i+1:], func(later killRecord) bool { return later.node == kill.node })
			return again < 0 || down.At.Before(r.kills[i+1+again].at)
		})
		if !followed {
			kept = append(kept, kill)
		}
	}
	return kept
}

// Run applies the schedule to c while Clients clients write and read through l, then settles
// the cluster and returns the ledger's six verdicts, the audit's seventh and, in a wide schedule, the DDL check's eighth. The schedule is logged before the first
// step. The caller creates the database and the bucket the ledger names and fails the test on
// a verdict that is not OK; a violation is a finding, never something Run repairs.
func (s Schedule) Run(t *testing.T, c *Cluster, l *Ledger) []Verdict {
	t.Helper()
	t.Logf("%s\n%s", s.Header(), s)
	r := &runner{t: t, c: c, l: l, s: s, unavail: map[string]bool{}, killedNow: map[string]bool{}, stalledNow: map[string]bool{}}
	r.audit = NewAudit(l, AuditOptions{DB: l.opts.DB, Bucket: l.opts.Bucket, Seed: s.Seed})
	r.watch = WatchMembers(c)
	defer r.watch.Stop()
	l.ExcuseLossesBy(r.watch, s.Profile.StopBound(), scheduleSettle)
	l.Note(c, "before the first step")
	var stop atomic.Bool
	var wg sync.WaitGroup
	wg.Add(1)
	go r.auditClient(&stop, &wg)
	for i := 0; i < s.Clients; i++ {
		wg.Add(1)
		go r.client(i, &stop, &wg)
	}
	r.start = time.Now()
	sleepTo := func(at time.Duration) {
		if wait := at - time.Since(r.start); wait > 0 {
			time.Sleep(wait)
		}
	}
	next := 0
	for next < len(s.Steps) || len(r.undos) > 0 {
		if len(r.undos) > 0 && (next >= len(s.Steps) || r.undos[0].due <= s.Steps[next].At) {
			undo := r.undos[0]
			r.undos = r.undos[1:]
			sleepTo(undo.due)
			r.l.Fault(undo.what)
			undo.do()
			continue
		}
		st := s.Steps[next]
		next++
		sleepTo(st.At)
		r.apply(st)
	}
	sleepTo(s.Duration)
	stop.Store(true)
	r.settle()
	wg.Wait()
	l.Note(c, "after settling")
	r.watch.Stop()
	if missed := r.watch.MissedEpochs(); len(missed) > 0 {
		t.Logf("the member watch read no state of epochs %v: a member committed down and active again inside one is not in the loss set", missed)
	}
	for _, kill := range r.killedNotDown() {
		t.Logf("%s was killed at %s and was back without being committed down: what it acknowledged with fewer copies than its concern is in its log and is not in the loss set", kill.node, kill.at.Format("15:04:05.000"))
	}
	lost := r.lossSet(l.Acks())
	t.Logf("declared loss set: %d ids excused", len(lost))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	verdicts := l.Check(ctx, c, CheckOptions{Lost: lost, Settle: scheduleSettle, StopDrain: c.opts.StopDrain})
	// The audit's keys are judged by the same declared loss set as the ledger's, computed from
	// the audit's own acknowledgements.
	auditLost := r.lossSet(r.audit.Acks())
	verdicts = append(verdicts, r.audit.Verify(ctx, c, scheduleSettle, auditLost))
	if s.Wide {
		verdicts = append(verdicts, r.verifyDDL(ctx, scheduleSettle))
	}
	return verdicts
}
