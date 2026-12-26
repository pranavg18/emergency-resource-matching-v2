package coordinator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/hashicorp/raft"

	"github.com/pranavg18/emergency-resource-matching-v2/internal/httpx"
)

// errNotLeader means that this coordinator does not lead, and that nothing was
// done. The call can safely be made again elsewhere.
var errNotLeader = httpx.NewError(http.StatusServiceUnavailable, "NOT_LEADER", "this coordinator does not lead")

// Lead is one period in which this coordinator leads the group.
type Lead struct {
	State SavedState // when it began, with a generation of its own

	group *Group
	raft  *raft.Raft
	term  uint64

	mu      sync.Mutex
	waiting *confirmation // the check that starts next
	running bool

	asking map[string]chan struct{} // the questions each coordinator has not answered; for check only
}

// start sets up everything a leading coordinator runs. It knows only what the
// group saved, as after a restart; the storage nodes are asked to register at
// once. replaced is called if one of them refuses this coordinator.
func (l *Lead) start(ctx context.Context, cfg Config, timings *Metrics, logger *slog.Logger, replaced func(reason string)) *API {
	nodes := &Nodes{Client: httpx.NewClient(), Generation: l.State.Generation, Replaced: replaced}
	// The registry asks for a sync whenever it admits a node as SYNCING; the
	// manager is created just below because it needs the router's shard locks.
	var syncer *SyncManager
	registry := NewRegistry(len(l.State.InSync), func(id string) { syncer.Request(id) }, logger)
	registry.Restore(l.State, l.Save)
	router := NewRouter(registry, nodes, logger)
	router.Metrics, router.Confirm = timings, l.Confirm
	syncer = NewSyncManager(registry, router, nodes, logger)
	syncer.Metrics = timings
	detector := &FailureDetector{
		Registry:    registry,
		Router:      router,
		Interval:    time.Duration(cfg.HeartbeatIntervalMS) * time.Millisecond,
		Timeout:     time.Duration(cfg.HeartbeatTimeoutMS) * time.Millisecond,
		RequestSync: syncer.Request,
		Logger:      logger,
	}
	go detector.Run(ctx)
	go registry.FollowWrites(ctx)
	context.AfterFunc(ctx, syncer.Stop)
	for _, url := range l.State.URLs {
		go func() {
			if _, err := nodes.call(ctx, http.MethodPost, NodeInfo{URL: url}, "/internal/takeover", nil, struct{}{}, NodeCallTimeout); err != nil {
				logger.Debug(fmt.Sprintf("telling %s about the new leader: %v", url, err))
			}
		}()
	}
	return &API{Config: cfg, Registry: registry, Router: router, Nodes: nodes, Group: l.group}
}

func propose(r *raft.Raft, cmd command) (any, error) {
	raw, err := json.Marshal(cmd)
	if err != nil {
		return nil, err
	}
	entry := r.Apply(raw, raftTimeout)
	if err := entry.Error(); err != nil {
		return nil, err
	}
	if err, failed := entry.Response().(error); failed {
		return nil, err
	}
	return entry.Response(), nil
}

// takeOver begins a lead with a new generation. That entry is confirmed by more
// than half of the group, and follows everything confirmed before it, so the
// state it returns is complete. It returns nil if the lead is lost already.
func (g *Group) takeOver(ctx context.Context, r *raft.Raft) *Lead {
	for ctx.Err() == nil && r.State() == raft.Leader {
		term := r.CurrentTerm()
		result, err := propose(r, command{Lead: &leadCommand{Clock: time.Now().UnixMilli(), Import: g.legacy}})
		if err != nil || r.CurrentTerm() != term {
			g.logger.Debug(fmt.Sprintf("taking over: %v", err))
			pause(ctx, 20*time.Millisecond)
			continue
		}
		g.retireLegacy()
		state := result.(SavedState)
		g.logger.Info(fmt.Sprintf("this coordinator leads now, generation %d", state.Generation))
		return &Lead{State: state, group: g, raft: r, term: term}
	}
	return nil
}

// retireLegacy renames the old state file: the group has its content now, and
// will soon know better.
func (g *Group) retireLegacy() {
	path := filepath.Join(g.cfg.DataDir, legacyStateFile)
	if err := os.Rename(path, path+".imported"); err == nil {
		g.logger.Info("continuing from the state in " + path)
	} else if !errors.Is(err, fs.ErrNotExist) {
		g.logger.Warn(fmt.Sprintf("cannot rename the old state file: %v", err))
	}
}

// Save returns once more than half of the group has state on disk. It fails if
// this lead is over.
func (l *Lead) Save(state SavedState) error {
	_, err := propose(l.raft, command{Save: &state})
	return err
}

// confirmation is one check that this lead is not over, shared by every read
// that arrived before it started.
type confirmation struct {
	done chan struct{}
	err  error
}

// Confirm returns nil if this coordinator still led at some moment after the
// call. Then no newer leader had acknowledged anything before the call, and a
// read that began after it returns nothing outdated.
//
// It asks the others for their latest term. A new leader needs the votes of
// more than half of the group, and whoever votes for it has its term from then
// on. So if more than half, this one included, know no later term, there was no
// new leader yet.
//
// The Raft library has a check of its own, VerifyLeader, but takes any reply
// that comes in, also one to an earlier question. A leader that was frozen
// could find such a reply waiting and wrongly conclude that it still leads.
func (l *Lead) Confirm() error {
	l.mu.Lock()
	c := l.waiting
	if c == nil {
		c = &confirmation{done: make(chan struct{})}
		l.waiting = c
	}
	if !l.running {
		l.running = true
		go l.confirmWaiting()
	}
	l.mu.Unlock()
	<-c.done
	return c.err
}

func (l *Lead) confirmWaiting() {
	for {
		l.mu.Lock()
		c := l.waiting
		l.waiting = nil
		l.running = c != nil
		l.mu.Unlock()
		if c == nil {
			return
		}
		c.err = l.check()
		close(c.done)
	}
}

// openQuestions is how many each coordinator may have not answered yet. One that
// is frozen would otherwise get another for almost every read, each on a
// connection of its own.
const openQuestions = 4

func (l *Lead) check() error {
	servers := l.raft.GetConfiguration().Configuration().Servers
	voters, agree := 0, 0
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	answers := make(chan bool, len(servers))
	for _, server := range servers {
		if server.Suffrage != raft.Voter {
			continue
		}
		voters++
		if server.ID == l.group.id {
			answers <- true // checked at the end
			continue
		}
		peer, _ := l.group.peer(nameOf(server.ID))
		open := l.asking[peer.Name]
		if open == nil {
			open = make(chan struct{}, openQuestions)
			if l.asking == nil {
				l.asking = map[string]chan struct{}{}
			}
			l.asking[peer.Name] = open
		}
		go func() {
			select {
			case open <- struct{}{}:
				defer func() { <-open }()
			case <-ctx.Done():
				return // the other answers were enough
			}
			// Once asked, it is not cancelled: that would cost the connection.
			status, err := l.group.ask(context.Background(), peer)
			answers <- err == nil && status.Joined && status.Term <= l.term
		}()
	}
	for left := voters; left > 0 && agree <= voters/2; left-- {
		if <-answers {
			agree++
		}
	}
	if agree <= voters/2 || l.raft.State() != raft.Leader || l.raft.CurrentTerm() != l.term {
		return errNotLeader
	}
	return nil
}
