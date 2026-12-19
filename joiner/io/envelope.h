#ifndef STREAMCOMBINER_JOINER_IO_ENVELOPE_H_
#define STREAMCOMBINER_JOINER_IO_ENVELOPE_H_

#include <cstdint>
#include <string_view>

#include "absl/status/statusor.h"
#include "core/types.h"

namespace streamcombiner::io {

// Decodes one Kafka record (an Envelope, HANDOFF.md 3.1) into the core's
// input record. `broker_time_ms` is the record's LogAppendTime. Fails if the
// payload is not a valid Envelope, has no payload, or carries an id that is
// not 16 bytes (docs/DECISIONS.md D-025).
absl::StatusOr<InRecord> DecodeEnvelope(std::string_view bytes, Topic topic,
                                        int64_t offset, int64_t broker_time_ms);

}  // namespace streamcombiner::io

#endif  // STREAMCOMBINER_JOINER_IO_ENVELOPE_H_
