#include <iostream>
#include <vector>
#include <thread>
#include <chrono>
#include <memory>
#include "Network.h"
#include "RaftNode.h"

static std::string roleName(Role r) {
    switch (r) {
        case Role::Leader: return "LEADER";
        case Role::Candidate: return "CANDIDATE";
        default: return "FOLLOWER";
    }
}

int main() {
    const int N = 5;
    Network net;
    for (int i = 0; i < N; i++) net.addNode(i);

    std::vector<std::unique_ptr<RaftNode>> nodes;
    for (int i = 0; i < N; i++) {
        std::vector<int> peers;
        for (int j = 0; j < N; j++) if (j != i) peers.push_back(j);
        nodes.push_back(std::make_unique<RaftNode>(i, peers, net));
    }

    for (auto& n : nodes) n->start();
    std::this_thread::sleep_for(std::chrono::seconds(1));

    int leaderId = -1;
    for (auto& n : nodes) if (n->getRole() == Role::Leader) leaderId = n->getId();
    std::cout << "\n--- leader elected: node " << leaderId << " ---\n\n";

    if (leaderId == -1) { std::cerr << "no leader elected, aborting demo\n"; return 1; }

    std::cout << ">>> submitting SET commands through the leader\n";
    nodes[leaderId]->submitCommand("SET name bits-goa");
    nodes[leaderId]->submitCommand("SET status building");
    nodes[leaderId]->submitCommand("SET days 10");

    std::this_thread::sleep_for(std::chrono::milliseconds(500));

    std::cout << "\n--- kv store on every live node (should all match) ---\n";
    for (auto& n : nodes) {
        std::string v;
        std::cout << "node " << n->getId() << " (commitIndex=" << n->getCommitIndex() << "): ";
        for (const char* k : {"name", "status", "days"}) {
            if (n->get(k, v)) std::cout << k << "=" << v << " ";
        }
        std::cout << "\n";
    }

    std::cout << "\n>>> crashing leader node " << leaderId << "\n";
    net.setCrashed(leaderId, true);
    nodes[leaderId]->stop();

    std::this_thread::sleep_for(std::chrono::seconds(1));

    int newLeaderId = -1;
    for (auto& n : nodes) if (n->getId() != leaderId && n->getRole() == Role::Leader) newLeaderId = n->getId();
    std::cout << "\n--- new leader: node " << newLeaderId << " ---\n";

    if (newLeaderId != -1) {
        std::cout << ">>> submitting one more command through the new leader\n";
        nodes[newLeaderId]->submitCommand("SET recovered yes");
        std::this_thread::sleep_for(std::chrono::milliseconds(500));

        std::cout << "\n--- kv store after re-election + new write ---\n";
        for (auto& n : nodes) {
            if (n->getId() == leaderId) { std::cout << "node " << n->getId() << ": CRASHED\n"; continue; }
            std::string v;
            std::cout << "node " << n->getId() << " (commitIndex=" << n->getCommitIndex() << "): ";
            for (const char* k : {"name", "status", "days", "recovered"}) {
                if (n->get(k, v)) std::cout << k << "=" << v << " ";
            }
            std::cout << "\n";
        }
    }

    for (auto& n : nodes) if (n->getId() != leaderId) n->stop();
    return 0;
}
