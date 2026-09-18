package raft

// The file ../raftapi/raftapi.go defines the interface that raft must
// expose to servers (or the tester), but see comments below for each
// of these functions for more details.
//
// In addition,  Make() creates a new raft peer that implements the
// raft interface.

import (
	//	"bytes"

	"math/rand"
	"sync"
	"time"

	//	"6.5840/labgob"
	"6.5840/labrpc"
	"6.5840/raftapi"
	tester "6.5840/tester1"
)

type State int

const (
	Leader State = iota
	Follower
	Candidate
)

const NoVote = -1
const HeartbeatInterval = 100 * time.Millisecond

type LogEntry struct {
	Term    int
	Command interface{}
}

// A Go object implementing a single Raft peer.
type Raft struct {
	mu        sync.Mutex          // Lock to protect shared access to this peer's state
	peers     []*labrpc.ClientEnd // RPC end points of all peers
	persister *tester.Persister   // Object to hold this peer's persisted state
	me        int                 // this peer's index into peers[]

	// Your data here (3A, 3B, 3C).
	// Look at the paper's Figure 2 for a description of what
	// state a Raft server must maintain.
	state       State
	currentTerm int
	votedFor    int
	log         []LogEntry

	commitIndex int // max committed in log

	lastApplied int // max applied in state-machine log

	nextIndex  []int // the pos of each follower's next log index
	matchIndex []int // the max pos of each follower's copied log index

	votes             int
	electionDeadline  time.Time
	heartbeatDeadline time.Time
	applyCh           chan raftapi.ApplyMsg // ch to kv server of commited log
}

// return currentTerm and whether this server
// believes it is the leader.
func (rf *Raft) GetState() (int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	return rf.currentTerm, rf.state == Leader
}

// save Raft's persistent state to stable storage,
// where it can later be retrieved after a crash and restart.
// see paper's Figure 2 for a description of what should be persistent.
// before you've implemented snapshots, you should pass nil as the
// second argument to persister.Save().
// after you've implemented snapshots, pass the current snapshot
// (or nil if there's not yet a snapshot).
func (rf *Raft) persist() {
	// Your code here (3C).
	// Example:
	// w := new(bytes.Buffer)
	// e := labgob.NewEncoder(w)
	// e.Encode(rf.xxx)
	// e.Encode(rf.yyy)
	// raftstate := w.Bytes()
	// rf.persister.Save(raftstate, nil)
}

// restore previously persisted state.
func (rf *Raft) readPersist(data []byte) {
	if data == nil || len(data) < 1 { // bootstrap without any state?
		return
	}
	// Your code here (3C).
	// Example:
	// r := bytes.NewBuffer(data)
	// d := labgob.NewDecoder(r)
	// var xxx
	// var yyy
	// if d.Decode(&xxx) != nil ||
	//    d.Decode(&yyy) != nil {
	//   error...
	// } else {
	//   rf.xxx = xxx
	//   rf.yyy = yyy
	// }
}

// how many bytes in Raft's persisted log?
func (rf *Raft) PersistBytes() int {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.persister.RaftStateSize()
}

// the service says it has created a snapshot that has
// all info up to and including index. this means the
// service no longer needs the log through (and including)
// that index. Raft should now trim its log as much as possible.
func (rf *Raft) Snapshot(index int, snapshot []byte) {
	// Your code here (3D).

}

type AppendEntriesArgs struct {
	Term         int
	LeaderID     int
	PrevLogIndex int

	PrevLogTerm  int
	LeaderCommit int
	Entries      []LogEntry
}

type AppendEntriesReply struct {
	Term    int
	Success bool
}

func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		reply.Success = false
		return
	}
	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.votedFor = NoVote
	}

	reply.Term = rf.currentTerm
	rf.state = Follower
	rf.resetElectionDeadlineLocked()

	if args.PrevLogIndex >= len(rf.log) ||
		rf.log[args.PrevLogIndex].Term != args.PrevLogTerm {
		reply.Success = false
		return
	}

	for i, entry := range args.Entries {
		index := args.PrevLogIndex + 1 + i

		if index < len(rf.log) {
			if rf.log[index].Term != entry.Term {
				rf.log = rf.log[:index]
				rf.log = append(rf.log, args.Entries[i:]...)
				break
			}
		} else {
			rf.log = append(rf.log, args.Entries[i:]...)
			break
		}
	}

	if args.LeaderCommit > rf.commitIndex {
		rf.commitIndex = min(args.LeaderCommit, len(rf.log)-1)
	}

	reply.Success = true
}

func (rf *Raft) sendAppendEntries(server int, args *AppendEntriesArgs, reply *AppendEntriesReply) bool {
	ok := rf.peers[server].Call("Raft.AppendEntries", args, reply)
	return ok
}

// example RequestVote RPC arguments structure.
// field names must start with capital letters!
type RequestVoteArgs struct {
	// Your data here (3A, 3B).
	Term         int
	CandidateId  int
	LastlogIndex int
	LastLogTerm  int
}

// example RequestVote RPC reply structure.
// field names must start with capital letters!
type RequestVoteReply struct {
	// Your data here (3A).
	Term        int
	VoteGranted bool
}

// example RequestVote RPC handler.
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	// Your code here (3A, 3B).
	rf.mu.Lock()
	defer rf.mu.Unlock()

	DPrintf("[S%d T%d] receive RequestVote from S%d, term=%d", rf.me, rf.currentTerm, args.CandidateId, args.Term)

	if rf.currentTerm > args.Term {
		reply.Term = rf.currentTerm
		reply.VoteGranted = false
		return
	}

	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.votedFor = NoVote
		rf.state = Follower
	}

	reply.Term = rf.currentTerm

	if rf.votedFor != NoVote && rf.votedFor != args.CandidateId {
		reply.VoteGranted = false
		return
	}

	myLastLogIndex := len(rf.log) - 1
	myLastLogTerm := rf.log[myLastLogIndex].Term

	isNew := args.LastLogTerm > myLastLogTerm ||
		(args.LastLogTerm == myLastLogTerm && args.LastlogIndex >= myLastLogIndex)

	if !isNew {
		reply.VoteGranted = false
		return
	}

	reply.VoteGranted = true
	rf.currentTerm = args.Term
	rf.votedFor = args.CandidateId
	rf.votes = 0
	rf.state = Follower
	rf.resetElectionDeadlineLocked()

	//DPrintf("[S%d T%d] grant vote to S%d", rf.me, rf.currentTerm, args.CandidateId)

}

// example code to send a RequestVote RPC to a server.
// server is the index of the target server in rf.peers[].
// expects RPC arguments in args.
// fills in *reply with RPC reply, so caller should
// pass &reply.
// the types of the args and reply passed to Call() must be
// the same as the types of the arguments declared in the
// handler function (including whether they are pointers).
//
// The labrpc package simulates a lossy network, in which servers
// may be unreachable, and in which requests and replies may be lost.
// Call() sends a request and waits for a reply. If a reply arrives
// within a timeout interval, Call() returns true; otherwise
// Call() returns false. Thus Call() may not return for a while.
// A false return can be caused by a dead server, a live server that
// can't be reached, a lost request, or a lost reply.
//
// Call() is guaranteed to return (perhaps after a delay) *except* if the
// handler function on the server side does not return.  Thus there
// is no need to implement your own timeouts around Call().
//
// look at the comments in ../labrpc/labrpc.go for more details.
//
// if you're having trouble getting RPC to work, check that you've
// capitalized all field names in structs passed over RPC, and
// that the caller passes the address of the reply struct with &, not
// the struct itself.
func (rf *Raft) sendRequestVote(server int, args *RequestVoteArgs, reply *RequestVoteReply) bool {
	ok := rf.peers[server].Call("Raft.RequestVote", args, reply)
	return ok
}

// the service using Raft (e.g. a k/v server) wants to start
// agreement on the next command to be appended to Raft's log. if this
// server isn't the leader, returns false. otherwise start the
// agreement and return immediately. there is no guarantee that this
// command will ever be committed to the Raft log, since the leader
// may fail or lose an election.
//
// the first return value is the index that the command will appear at
// if it's ever committed. the second return value is the current
// term. the third return value is true if this server believes it is
// the leader.
func (rf *Raft) Start(command interface{}) (int, int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	// Your code here (3B).
	if rf.state != Leader {
		return 0, 0, false
	}

	rf.log = append(rf.log, LogEntry{
		Term:    rf.currentTerm,
		Command: command,
	})

	rf.matchIndex[rf.me] = len(rf.log) - 1
	index := len(rf.log) - 1

	return index, rf.currentTerm, true
}

func (rf *Raft) requestVoteFrom(server int, args RequestVoteArgs) {
	var reply RequestVoteReply

	if !rf.sendRequestVote(server, &args, &reply) {
		return
	}

	rf.mu.Lock()
	defer rf.mu.Unlock()

	// 对方 term 更大：自己退回 follower
	if reply.Term > rf.currentTerm {
		rf.currentTerm = reply.Term
		rf.state = Follower
		rf.votedFor = NoVote
		rf.resetElectionDeadlineLocked()
		return
	}

	// 旧选举的迟到回复
	if rf.state != Candidate || rf.currentTerm != args.Term {
		return
	}

	if reply.VoteGranted {
		rf.votes++

		if rf.votes > len(rf.peers)/2 {
			rf.state = Leader
			rf.heartbeatDeadline = time.Now()

			for i := range rf.peers {
				rf.nextIndex[i] = len(rf.log)
				rf.matchIndex[i] = 0
			}

			rf.matchIndex[rf.me] = len(rf.log) - 1

			DPrintf("[S%d T%d] become Leader",
				rf.me, rf.currentTerm)
		}
	}
}

func (rf *Raft) advanceCommitIndexLocked() {

	for n := len(rf.log) - 1; n > rf.commitIndex; n-- {
		if rf.log[n].Term != rf.currentTerm {
			continue
		}

		count := 0

		for i := range rf.peers {
			if rf.matchIndex[i] >= n {
				count++
			}
		}
		if count > len(rf.peers)/2 {
			rf.commitIndex = n
			return
		}
	}

}

func (rf *Raft) replicateToPeer(server int) {
	// 1. 锁内读取并复制共享状态。
	rf.mu.Lock()

	if rf.state != Leader {
		rf.mu.Unlock()
		return
	}

	next := rf.nextIndex[server]

	args := AppendEntriesArgs{
		Term:         rf.currentTerm,
		LeaderID:     rf.me,
		PrevLogIndex: next - 1,
		PrevLogTerm:  rf.log[next-1].Term,
		Entries:      append([]LogEntry(nil), rf.log[next:]...),
		LeaderCommit: rf.commitIndex,
	}

	rf.mu.Unlock()

	// 2. 锁外发送 RPC。
	var reply AppendEntriesReply
	if !rf.sendAppendEntries(server, &args, &reply) {
		return
	}

	// 3. 下一步再在这里加锁，根据 reply 更新
	// nextIndex[server]、matchIndex[server]、currentTerm 等。
	rf.mu.Lock()

	if reply.Term > rf.currentTerm {
		rf.currentTerm = reply.Term
		rf.votedFor = NoVote
		rf.state = Follower
		rf.resetElectionDeadlineLocked()

		rf.mu.Unlock()
		return
	}

	// 旧选举的迟到回复
	if rf.state != Leader || rf.currentTerm != args.Term {
		rf.mu.Unlock()
		return
	}

	if reply.Success {
		lastMatched := args.PrevLogIndex + len(args.Entries)

		rf.matchIndex[server] = lastMatched
		rf.nextIndex[server] = lastMatched + 1
		rf.advanceCommitIndexLocked()

		rf.mu.Unlock()
		return
	}

	retry := false
	if rf.nextIndex[server] == args.PrevLogIndex+1 && rf.nextIndex[server] > 1 {
		rf.nextIndex[server]--
		retry = true
	}
	rf.mu.Unlock()

	if retry {
		go rf.replicateToPeer(server)
	}
}

func (rf *Raft) ticker() {
	for {
		time.Sleep(10 * time.Millisecond)

		rf.mu.Lock()
		now := time.Now()

		if rf.state == Leader {
			if now.After(rf.heartbeatDeadline) {
				rf.heartbeatDeadline = now.Add(HeartbeatInterval)
				rf.mu.Unlock()

				for server := range rf.peers {
					if server == rf.me {
						continue
					}
					go rf.replicateToPeer(server)
				}
				continue
			}

			rf.mu.Unlock()
			continue
		}

		if now.Before(rf.electionDeadline) {
			rf.mu.Unlock()
			continue
		}

		rf.currentTerm++
		rf.state = Candidate
		rf.votedFor = rf.me
		rf.votes = 1
		rf.resetElectionDeadlineLocked()

		lastLogIndex := len(rf.log) - 1
		args := RequestVoteArgs{
			Term:         rf.currentTerm,
			CandidateId:  rf.me,
			LastlogIndex: lastLogIndex,
			LastLogTerm:  rf.log[lastLogIndex].Term,
		}
		rf.mu.Unlock()

		for server := range rf.peers {
			if server == rf.me {
				continue
			}
			go rf.requestVoteFrom(server, args)
		}
	}
}

func (rf *Raft) applier() {
	for {
		rf.mu.Lock()

		if rf.lastApplied >= rf.commitIndex {
			rf.mu.Unlock()
			time.Sleep(10 * time.Millisecond)
			continue
		}
		rf.lastApplied++
		index := rf.lastApplied
		commend := rf.log[index].Command

		rf.mu.Unlock()

		amsg := raftapi.ApplyMsg{
			CommandValid: true,
			Command:      commend,
			CommandIndex: index,
		}

		rf.applyCh <- amsg
	}
}

// the service or tester wants to create a Raft server. the ports
// of all the Raft servers (including this one) are in peers[]. this
// server's port is peers[me]. all the servers' peers[] arrays
// have the same order. persister is a place for this server to
// save its persistent state, and also initially holds the most
// recent saved state, if any. applyCh is a channel on which the
// tester or service expects Raft to send ApplyMsg messages.
// Make() must return quickly, so it should start goroutines
// for any long-running work.
func Make(peers []*labrpc.ClientEnd, me int,
	persister *tester.Persister, applyCh chan raftapi.ApplyMsg) raftapi.Raft {
	rf := &Raft{}
	rf.peers = peers
	rf.persister = persister
	rf.me = me

	// Your initialization code here (3A, 3B, 3C).
	rf.currentTerm = 0
	rf.state = Follower
	rf.votes = 0
	rf.votedFor = NoVote
	rf.resetElectionDeadlineLocked()

	rf.log = []LogEntry{
		{Term: 0}, // dummy entry
	}

	rf.commitIndex = 0
	rf.lastApplied = 0

	rf.nextIndex = make([]int, len(peers))
	rf.matchIndex = make([]int, len(peers))

	rf.applyCh = applyCh
	//DPrintf("[S%d] begin make server", rf.me)

	// initialize from state persisted before a crash
	rf.readPersist(persister.ReadRaftState())

	// start ticker goroutine to start elections
	//DPrintf("[S%d] start ticker", rf.me)
	go rf.ticker()

	go rf.applier()

	return rf
}

func (rf *Raft) resetElectionDeadlineLocked() {
	timeout := 200 + rand.Intn(100) // 400~700ms
	rf.electionDeadline = time.Now().Add(
		time.Duration(timeout) * time.Millisecond,
	)
}
