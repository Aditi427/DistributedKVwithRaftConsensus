#pragma once
#include <vector>
#include <map>
#include <mutex>
#include <thread>
#include <atomic>
#include <chrono>
#include <random>
#include <unordered_map>
#include <string>
#include "Message.h"
#include "Network.h"

enum class Role { Follower, Candidate, Leader };

// Pulled out as a free function so it's unit-testable without spinning up
// a whole cluster: majority of N nodes (including self) is floor(N/2)+1.
inline int majorityFor(size_t clusterSize) {
    return static_cast<int>(clusterSize) / 2 + 1;
}

class RaftNode {
public:
    RaftNode(int id, std::vector<int> peers, Network& net);

    void start();
    void stop();

    Role getRole();
    int getTerm();
    int getId() const { return id; }

    // Appends to the leader's log. Returns false immediately if this node
    // isn't leader. Does NOT block until committed -- check commitIndex /
    // the kv store afterward if you need to know it landed.
    bool submitCommand(const std::string& cmd);

    // Snapshot read straight from local state (not routed through consensus).
    // Simplification worth calling out: this can return stale data if called
    // on a partitioned-away node. Real Raft uses read-index/leases for
    // linearizable reads -- documented as future work.
    bool get(const std::string& key, std::string& outValue);

    int getCommitIndex();

private:
    void run();
    void processMessage(const Message& msg);
    void checkElectionTimeout();
    void replicateToAll();          // leader: send AppendEntries (real entries or heartbeat) to every peer
    void becomeLeaderLocked();      // caller must hold mtx
    void applyCommittedLocked();    // caller must hold mtx
    void applyCommandToKVLocked(const std::string& cmd); // caller must hold mtx
    void resetElectionDeadline();
    int randomElectionTimeoutMs();

    int lastLogIndexLocked() const { return static_cast<int>(log.size()) - 1; }
    int termAtLocked(int idx) const; // -1 for out-of-range, 0 for idx < 0 (sentinel)

    int id;
    std::vector<int> peers;
    Network& net;

    std::mutex mtx; // guards every field below
    Role role = Role::Follower;
    int currentTerm = 0;
    int votedFor = -1;
    std::vector<LogEntry> log;
    int votesReceived = 0;

    int commitIndex = -1;
    int lastApplied = -1;
    std::unordered_map<int, int> nextIndex;   // leader-only
    std::unordered_map<int, int> matchIndex;  // leader-only

    std::map<std::string, std::string> kv; // the "state machine"

    std::chrono::steady_clock::time_point electionDeadline;
    std::chrono::steady_clock::time_point lastHeartbeatSent;

    std::atomic<bool> running{false};
    std::thread worker;
    std::mt19937 rng;
};
