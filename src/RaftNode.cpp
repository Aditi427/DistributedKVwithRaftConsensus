#include "RaftNode.h"
#include <iostream>
#include <sstream>
#include <algorithm>

RaftNode::RaftNode(int id_, std::vector<int> peers_, Network& net_)
    : id(id_), peers(std::move(peers_)), net(net_), rng(std::random_device{}() + id_) {}

int RaftNode::randomElectionTimeoutMs() {
    std::uniform_int_distribution<int> dist(300, 600);
    return dist(rng);
}

void RaftNode::resetElectionDeadline() {
    electionDeadline = std::chrono::steady_clock::now() +
                        std::chrono::milliseconds(randomElectionTimeoutMs());
}

void RaftNode::start() {
    running = true;
    resetElectionDeadline();
    worker = std::thread(&RaftNode::run, this);
}

void RaftNode::stop() {
    running = false;
    if (worker.joinable()) worker.join();
}

Role RaftNode::getRole() {
    std::lock_guard<std::mutex> lk(mtx);
    return role;
}

int RaftNode::getTerm() {
    std::lock_guard<std::mutex> lk(mtx);
    return currentTerm;
}

int RaftNode::getCommitIndex() {
    std::lock_guard<std::mutex> lk(mtx);
    return commitIndex;
}

bool RaftNode::submitCommand(const std::string& cmd) {
    std::lock_guard<std::mutex> lk(mtx);
    if (role != Role::Leader) return false;
    log.push_back({currentTerm, cmd});
    // Leader's own matchIndex is implicitly lastLogIndex; recorded via the
    // commit-index scan in the AppendEntriesReply handler, so nothing else
    // to do here -- replication happens on the next tick.
    return true;
}

bool RaftNode::get(const std::string& key, std::string& outValue) {
    std::lock_guard<std::mutex> lk(mtx);
    auto it = kv.find(key);
    if (it == kv.end()) return false;
    outValue = it->second;
    return true;
}

int RaftNode::termAtLocked(int idx) const {
    if (idx < 0) return 0; // sentinel "before the log started"
    if (idx >= static_cast<int>(log.size())) return -1; // invalid
    return log[idx].term;
}

void RaftNode::applyCommandToKVLocked(const std::string& cmd) {
    std::istringstream iss(cmd);
    std::string op, key, value;
    iss >> op >> key;
    if (op == "SET") {
        iss >> value;
        kv[key] = value;
    } else if (op == "DEL") {
        kv.erase(key);
    }
    // unrecognized ops are ignored -- fine for this project's scope
}

void RaftNode::applyCommittedLocked() {
    while (lastApplied < commitIndex) {
        lastApplied++;
        applyCommandToKVLocked(log[lastApplied].command);
    }
}

void RaftNode::becomeLeaderLocked() {
    role = Role::Leader;
    nextIndex.clear();
    matchIndex.clear();
    int nextIdx = lastLogIndexLocked() + 1;
    for (int p : peers) {
        nextIndex[p] = nextIdx;
        matchIndex[p] = -1;
    }
    std::cout << "[node " << id << "] became LEADER for term " << currentTerm << "\n";
}

void RaftNode::run() {
    while (running) {
        Message msg;
        if (net.receive(id, msg, 20)) {
            processMessage(msg);
        }
        checkElectionTimeout();

        bool shouldReplicate = false;
        {
            std::lock_guard<std::mutex> lk(mtx);
            if (role == Role::Leader) {
                auto now = std::chrono::steady_clock::now();
                if (now - lastHeartbeatSent >= std::chrono::milliseconds(100)) {
                    lastHeartbeatSent = now;
                    shouldReplicate = true;
                }
            }
        }
        if (shouldReplicate) replicateToAll();
    }
}

void RaftNode::processMessage(const Message& msg) {
    std::lock_guard<std::mutex> lk(mtx);

    // Rule that applies to every RPC: if we see a higher term, step down.
    if (msg.term > currentTerm) {
        currentTerm = msg.term;
        role = Role::Follower;
        votedFor = -1;
        votesReceived = 0;
    }

    switch (msg.type) {
        case MsgType::RequestVote: {
            Message reply;
            reply.type = MsgType::RequestVoteReply;
            reply.from = id;
            reply.to = msg.from;
            reply.term = currentTerm;

            bool grant = false;
            bool candidateLogOk =
                (msg.lastLogTerm > termAtLocked(lastLogIndexLocked())) ||
                (msg.lastLogTerm == termAtLocked(lastLogIndexLocked()) &&
                 msg.lastLogIndex >= lastLogIndexLocked());

            if (msg.term >= currentTerm && (votedFor == -1 || votedFor == msg.candidateId) &&
                candidateLogOk) {
                grant = true;
                votedFor = msg.candidateId;
                resetElectionDeadline();
            }
            reply.voteGranted = grant;
            net.send(reply);
            break;
        }

        case MsgType::RequestVoteReply: {
            if (role == Role::Candidate && msg.term == currentTerm && msg.voteGranted) {
                votesReceived++;
                if (votesReceived >= majorityFor(peers.size() + 1)) {
                    becomeLeaderLocked();
                }
            }
            break;
        }

        case MsgType::AppendEntries: {
            Message reply;
            reply.type = MsgType::AppendEntriesReply;
            reply.from = id;
            reply.to = msg.from;
            reply.term = currentTerm;

            if (msg.term < currentTerm) {
                reply.success = false;
                net.send(reply);
                break;
            }
            role = Role::Follower;
            resetElectionDeadline();

            // Consistency check against msg.prevLogIndex / prevLogTerm.
            if (msg.prevLogIndex >= 0) {
                if (msg.prevLogIndex > lastLogIndexLocked() ||
                    termAtLocked(msg.prevLogIndex) != msg.prevLogTerm) {
                    reply.success = false;
                    net.send(reply);
                    break;
                }
            }

            int idx = msg.prevLogIndex + 1;
            for (size_t i = 0; i < msg.entries.size(); i++, idx++) {
                if (idx <= lastLogIndexLocked()) {
                    if (log[idx].term != msg.entries[i].term) {
                        log.resize(idx);        // drop conflicting suffix
                        log.push_back(msg.entries[i]);
                    }
                    // else: identical entry already present, nothing to do
                } else {
                    log.push_back(msg.entries[i]);
                }
            }

            if (msg.leaderCommit > commitIndex) {
                commitIndex = std::min(msg.leaderCommit, lastLogIndexLocked());
                applyCommittedLocked();
            }

            reply.success = true;
            reply.matchIndex = msg.prevLogIndex + static_cast<int>(msg.entries.size());
            net.send(reply);
            break;
        }

        case MsgType::AppendEntriesReply: {
            if (role != Role::Leader || msg.term != currentTerm) break; // stale reply

            if (msg.success) {
                matchIndex[msg.from] = msg.matchIndex;
                nextIndex[msg.from] = msg.matchIndex + 1;

                // Advance commitIndex: highest N reachable by a majority,
                // and Raft's safety rule -- only commit entries from the
                // CURRENT term directly (older-term entries ride along).
                for (int N = lastLogIndexLocked(); N > commitIndex; N--) {
                    if (log[N].term != currentTerm) continue;
                    int count = 1; // leader counts itself
                    for (auto& [peer, mi] : matchIndex) if (mi >= N) count++;
                    if (count >= majorityFor(peers.size() + 1)) {
                        commitIndex = N;
                        applyCommittedLocked();
                        break;
                    }
                }
            } else {
                if (nextIndex[msg.from] > 0) nextIndex[msg.from]--;
            }
            break;
        }
    }
}

void RaftNode::checkElectionTimeout() {
    std::lock_guard<std::mutex> lk(mtx);
    if (role == Role::Leader) return;
    if (std::chrono::steady_clock::now() < electionDeadline) return;

    currentTerm++;
    role = Role::Candidate;
    votedFor = id;
    votesReceived = 1; // votes for itself
    resetElectionDeadline();
    std::cout << "[node " << id << "] election timeout -> starting election for term "
              << currentTerm << "\n";

    Message rv;
    rv.type = MsgType::RequestVote;
    rv.from = id;
    rv.term = currentTerm;
    rv.candidateId = id;
    rv.lastLogIndex = lastLogIndexLocked();
    rv.lastLogTerm = termAtLocked(lastLogIndexLocked());
    for (int p : peers) {
        rv.to = p;
        net.send(rv);
    }
}

void RaftNode::replicateToAll() {
    std::vector<Message> toSend;
    {
        std::lock_guard<std::mutex> lk(mtx);
        if (role != Role::Leader) return;
        for (int p : peers) {
            int ni = nextIndex.count(p) ? nextIndex[p] : lastLogIndexLocked() + 1;
            int prevIdx = ni - 1;

            Message ae;
            ae.type = MsgType::AppendEntries;
            ae.from = id;
            ae.to = p;
            ae.term = currentTerm;
            ae.leaderId = id;
            ae.prevLogIndex = prevIdx;
            ae.prevLogTerm = termAtLocked(prevIdx);
            ae.leaderCommit = commitIndex;
            if (ni <= lastLogIndexLocked()) {
                ae.entries.assign(log.begin() + ni, log.end());
            }
            toSend.push_back(ae);
        }
    }
    for (auto& ae : toSend) net.send(ae);
}
