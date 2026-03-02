package raft

// The file raftapi/raft.go defines the interface that raft must
// expose to servers (or the tester), but see comments below for each
// of these functions for more details.
//
// Make() creates a new raft peer that implements the raft interface.

import (
	//	"bytes"

	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	//	"6.5840/labgob"
	"6.5840/labrpc"
	"6.5840/raftapi"
	tester "6.5840/tester1"
)

// Server State Definitions (Follower, Candidate, Leader)
const (
	StateFollower  = 0
	StateCandidate = 1
	StateLeader    = 2
)

// A Go object implementing a single Raft peer.
type Raft struct {
	mu        sync.Mutex          // Lock to protect shared access to this peer's state
	peers     []*labrpc.ClientEnd // RPC end points of all peers
	persister *tester.Persister   // Object to hold this peer's persisted state
	me        int                 // this peer's index into peers[]
	dead      int32               // set by Kill()

	// Your data here (3A, 3B, 3C).
	// --- 3A ---
	// 1. Persistent state on all servers (모든 서버의 영구 상태)
	currentTerm int // 내가 본 가장 높은 Term (초기값 0)
	votedFor    int // 현재 Term에서 표를 던진 후보자 ID (없으면 -1(null대신))
	log				 []LogEntry // 로그 엔트리들 (첫 인덱스는 1이지만, Go slice는 0부터 시작함에 주의)
	RequestVoteArgs
	// 2. Volatile state on all servers (모든 서버의 휘발성 상태)
	committedIndex int // 커밋되었다고 알려진 가장 높은 로그 인덱스 (초기값 0)
	lastApplied    int // 상태 머신(State Machine)에 적용된 가장 높은 로그 인덱스 (초기값 0)
	
	// 3. Volatile state on leaders (리더만 가지는 상태 - 선거 직후 초기화)
	nextIndex  []int // 각 서버에 보낼 다음 로그 엔트리의 인덱스 (초기값: 리더 마지막 로그 인덱스 + 1)
	matchIndex []int // 각 서버에 복제된 것으로 확인된 가장 높은 로그 인덱스 (초기값 0)

	// 4. 기타 구현에 필요한 상태 (논문에는 없지만 구현상 필요)
	state       int       // 현재 상태 (Follower, Candidate, Leader)
	lastHeartbeat time.Time // 마지막으로 하트비트(또는 투표 요청)를 받은 시간 (선거 타임아웃 체크용)
	// Look at the paper's Figure 2 for a description of what
	// state a Raft server must maintain.
}

// 로그 엔트리 구조체 필요 (따로 정의)
type LogEntry struct {
	Term    int         // 이 명령이 리더에 의해 받아들여진 Term
	Command interface{} // 상태 머신이 실행할 명령어 (ex: "x=3")
}

// return currentTerm and whether this server
// believes it is the leader.
func (rf *Raft) GetState() (int, bool) {

	var term int
	var isleader bool
	// Your code here (3A).
	return term, isleader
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


// example RequestVote RPC arguments structure.
// field names must start with capital letters!
type RequestVoteArgs struct {
	// Your data here (3A, 3B).
	// Term: 나의 현재 Term (Step 1에서 바꿨지?)
	// CandidateId: 나 (rf.me)
	// LastLogIndex & LastLogTerm : Raft 규칙 - "나보다 멍청한(로그가 짧거나 옛날 것인) 애는 리더 시키지 말자"
	Term int 
	CandidateId int
	LastLogIndex int
	LastLogTerm int
}

// example RequestVote RPC reply structure.
// field names must start with capital letters!
type RequestVoteReply struct {
	// Your data here (3A).
}

// example RequestVote RPC handler.
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	// Your code here (3A, 3B).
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
// may fail or lose an election. even if the Raft instance has been killed,
// this function should return gracefully.
//
// the first return value is the index that the command will appear at
// if it's ever committed. the second return value is the current
// term. the third return value is true if this server believes it is
// the leader.
func (rf *Raft) Start(command interface{}) (int, int, bool) {
	index := -1
	term := -1
	isLeader := true

	// Your code here (3B).


	return index, term, isLeader
}

// the tester doesn't halt goroutines created by Raft after each test,
// but it does call the Kill() method. your code can use killed() to
// check whether Kill() has been called. the use of atomic avoids the
// need for a lock.
//
// the issue is that long-running goroutines use memory and may chew
// up CPU time, perhaps causing later tests to fail and generating
// confusing debug output. any goroutine with a long-running loop
// should call killed() to check whether it should stop.
func (rf *Raft) Kill() {
	atomic.StoreInt32(&rf.dead, 1)
	// Your code here, if desired.
}

func (rf *Raft) killed() bool {
	z := atomic.LoadInt32(&rf.dead)
	return z == 1
}

func (rf *Raft) startElection()  {
	// 1. 내부 상태 변경
	// currentTerm 증가
	// 자신에게 투표
	// election timer reset
	// 모든 다른 서버들에게 RequestVote RPCs 전송
	rf.currentTerm +=1
	rf.state = StateCandidate
	rf.votedFor	= rf.me
	rf.lastHeartbeat = time.Now()

	// 2. RPC Args 준비


	// 3. 모든 Peer에게 병렬로 RPC 전송 및 개표
    // (votes 변수를 하나 만들어서 개수를 세야겠지?)

	for peer := range rf.peers  {

		go func(server int){
			reply = rf.sendRequestVote(server, , )
			// 이외에 뭔가 해야 할 것들 있을 텐데..

			//투표 집계 (Vote Counting)
			if reply.voteGranted == true {
				votes += 1
			}

			if votes >= ((rf.peers)/2 + 1) {
				rf.state = StateLeader

				//역풍 맞음 (Term 확인)
				if reply.Term > rf.currentTerm {
					rf.state = StateFollower
					persist()
				}
			}
		
		}(peer)


	}
	// 조건문 : 대다수 서버들로부터 투표 받은 경우 리더로 변경
	// 조건문 : 새로운 리더로부터 AppendEntries RPC 받으면 follower로 변경
	// 조건문 : election timeout 경과했을 때, 새로운 선거 시작  
}

func (rf *Raft) ticker() {
	for rf.killed() == false {
		// Your code here (3A)
		
		// 1. 잠시 대기 (루프가 너무 빨리 돌면 CPU 폭발함)
		// 보통 10ms ~ 50ms 정도 잡니다.
		time.Sleep(10 * time.Millisecond)

		// Check if a leader election should be started.
		rf.mu.Lock()

		defaultElectionTimeout := 300 // milliseconds - raft 논문 150ms, 테스트 통과용으로 조금 길게 잡음(300ms)
		electionTimeout := defaultElectionTimeout + rand.Intn(defaultElectionTimeout)

    switch rf.state {
		case StateFollower, StateCandidate: //Follower, Candidate 둘다 로직 비슷하여 묶어서 처리
			// 팔로워 상태일 때, 선거 타임아웃 지났는지 확인
			if time.Since(rf.lastHeartbeat) >= time.Duration(electionTimeout)*time.Millisecond {
				// 선거 타임아웃 지남 -> 후보자 상태로 전환 및 선거 시작
				// 선거 시작 코드 추가 (Term 증가, 자기 자신에게 투표, RequestVote RPC 전송 등)
				rf.startElection()
			}

		case StateLeader:
			// 리더 상태일 때, 주기적으로 하트비트 전송
			// 하트비트 전송 코드 추가 (AppendEntries RPC 전송)
			// 리더는 타임아웃 체크 안 함
			// 대신 별도의 로직으로 하트비트를 보내야 하는데,
			// 보통 Ticker 안에서 하기보다 별도 고루틴이나 여기서 빈도 조절을 함.
			// (일단 3A 단계에선 여기서 매번 보내면 너무 빠르니 주의)
			rf.sendHeartbeats()
		}
		
		rf.mu.Unlock()
		
		// pause for a random amount of time between 50 and 350
		// milliseconds.
		ms := 50 + (rand.Int63() % 300)
		time.Sleep(time.Duration(ms) * time.Millisecond)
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
	rf.state = StateFollower // 처음엔 모두 팔로워

	rf.currentTerm = 0
	rf.votedFor = -1 // null
	
	rf.log = make([]LogEntry, 0)
	// 1-based index(Raft 논문 내 정의된 로그 인덱스)를 맞추기 위함
	// 더미 엔트리 추가 (Index 1부터 실제 데이터 시작)
	rf.log = append(rf.log, LogEntry{Term: 0, Command: nil})
	
	rf.committedIndex = 0
	rf.lastApplied = 0

	rf.nextIndex = make([]int, len(rf.peers))
	rf.matchIndex = make([]int, len(rf.peers))

	rf.lastHeartbeat = time.Now()

	// initialize from state persisted before a crash
	rf.readPersist(persister.ReadRaftState())

	// start ticker goroutine to start elections
	go rf.ticker()
	
	return rf
}
