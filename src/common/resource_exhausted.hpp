#pragma once
#include <stdexcept>

namespace chunkstore {
class StorageError : public std::runtime_error { public: using std::runtime_error::runtime_error; };
class StorageUnavailable : public StorageError { public: using StorageError::StorageError; };
// Admission rejection is a typed unavailable replica, so quorum operations
// can continue using the remaining positions. Local user admission rejects
// before assigning its LSN; replica admission rejects before payload mutation.
class ResourceExhausted : public StorageUnavailable {
public:
    using StorageUnavailable::StorageUnavailable;
};
}
