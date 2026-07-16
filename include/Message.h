#pragma once
#include <vector>
#include <string>

// One flat struct for all RPC types, tagged by `type`. This is a simplification
// over real Raft (which uses distinct RequestVote/AppendEntries structs, often
// via protobuf) -- fine for a learning project, called out in the README.
enum class MsgType { RequestVote, RequestVoteReply, AppendEntries, AppendEntriesReply };

struct LogEntry {
    int term = 0;
    std::string command; // e.g. "SET key value" or "DEL key"
};

struct Message {
    MsgType type;
    int from = -1;
    int to = -1;

    // RequestVote fields
    int term = 0;
    int candidateId = -1;
    int lastLogIndex = -1;
    int lastLogTerm = 0;

    // RequestVoteReply fields
    bool voteGranted = false;

    // AppendEntries fields (entries/prevLog* unused until log-replication milestone)
    int leaderId = -1;
    int prevLogIndex = -1;
    int prevLogTerm = 0;
    std::vector<LogEntry> entries;
    int leaderCommit = -1;

    // AppendEntriesReply fields
    bool success = false;
    int matchIndex = -1;
};
