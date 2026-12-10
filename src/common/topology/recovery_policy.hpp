#pragma once
#include "fmaster.pb.h"
#include <stdexcept>
namespace chunkstore::master {
struct RecoveryPolicy {
    bool paused, balance;
    unsigned active, scan, page, round_ms, retry_min, retry_max;
    explicit RecoveryPolicy(const ::fstore::master::v1::RecoveryScheduling& p)
        : paused(p.paused()), balance(p.balance_volumes()),
          active(p.has_max_active() ? p.max_active() : 16), scan(p.has_scan_pgs() ? p.scan_pgs() : 256),
          page(p.has_page_chunks() ? p.page_chunks() : 16), round_ms(p.has_round_budget_ms() ? p.round_budget_ms() : 1000),
          retry_min(p.has_retry_min_ms() ? p.retry_min_ms() : 1000), retry_max(p.has_retry_max_ms() ? p.retry_max_ms() : 60000) {
        if (!active || active > 256 || !scan || scan > 4096 || !page || page > 128 || !round_ms || round_ms > 60000 ||
            retry_min < 100 || retry_max < retry_min || retry_max > 3600000 || (p.has_scrub_pages() && p.scrub_pages() > 1024)) throw std::invalid_argument("invalid recovery scheduling policy");
    }
};
}
