#pragma once

#include "fha_storage.hpp"

#include <map>
#include <optional>
#include <thread>
#include <vector>

namespace chunkstore::fha {

// State machines execute on the shard's fixed OS owner thread. apply() must
// either complete the operation or leave the state unchanged. A failed apply
// after a durable append requires recovery before serving further requests.
class Fsm {
public:
    virtual ~Fsm() = default;
    virtual void validate(std::string_view command) const = 0;
    virtual void apply(std::uint64_t lsn, std::string_view command) = 0;
    virtual std::string snapshot() const = 0;
    virtual void restore(std::uint64_t lsn, std::string_view snapshot) = 0;
    virtual std::uint64_t last_applied() const = 0;
};

// Versioned, checksummed Set command. Keys and values are arbitrary byte
// strings, including empty strings. Validate before appending to the journal.
std::string encode_set(std::string_view key, std::string_view value);
struct SetEntry {
    std::string key;
    std::string value;
    bool operator==(const SetEntry&) const = default;
};
inline constexpr std::size_t max_set_batch_entries = 4096;
// One atomic FSM operation and one LSN. Empty batches and duplicate keys are
// rejected. The complete encoded batch must fit the same journal payload cap.
std::string encode_set_batch(const std::vector<SetEntry>& entries);
// Validates both the original Set operation and an atomic Set batch.
void validate_set(std::string_view command);

class KvFsm final : public Fsm {
public:
    KvFsm();
    ~KvFsm() override;
    KvFsm(const KvFsm&) = delete;
    KvFsm& operator=(const KvFsm&) = delete;

    void validate(std::string_view command) const override;
    void apply(std::uint64_t lsn, std::string_view command) override;
    std::string snapshot() const override;
    // restore(0, {}) resets the initial empty state. Every other restore must
    // supply a complete snapshot whose embedded LSN matches the argument.
    void restore(std::uint64_t lsn, std::string_view snapshot) override;
    std::uint64_t last_applied() const override;
    std::optional<std::string> get(std::string_view key) const;
    // Byte-ordered prefix scan. nullopt starts at the first matching key;
    // a present cursor is exclusive, including a present empty-string cursor.
    // Zero limit returns no rows. Limits above max_set_batch_entries reject.
    std::vector<SetEntry> scan(std::string_view prefix, std::optional<std::string_view> start_after,
                               std::size_t limit) const;
    std::size_t size() const;

private:
    void check_owner() const;
    const std::thread::id owner_;
    std::map<std::string, std::string, std::less<>> values_;
    std::uint64_t last_applied_ = 0;
    std::string last_command_;
};

} // namespace chunkstore::fha
