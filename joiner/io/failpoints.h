#ifndef STREAMCOMBINER_JOINER_IO_FAILPOINTS_H_
#define STREAMCOMBINER_JOINER_IO_FAILPOINTS_H_

#include <string_view>

#include "absl/status/status.h"

namespace streamcombiner::io {

// Simulated hard crashes (HANDOFF.md 5.6). Each named failpoint has a firing
// probability, 0 by default. When one fires, the process logs the name and
// calls std::_Exit(137): no destructors, no flushing of open batches.
//
// Names: mid_batch, after_output_put, after_redis, after_ckpt_data,
// after_ckpt_pointer.

// Parses "name:prob,name:prob" (the STREAMCOMBINER_FAILPOINTS format) and
// sets those probabilities. Unknown names or probabilities outside [0, 1] are
// errors, and nothing is changed.
absl::Status ConfigureFailpoints(std::string_view spec);

// Sets one failpoint's probability (also the admin SetFailpoint hook).
absl::Status SetFailpoint(std::string_view name, double probability);

// Evaluates a failpoint. Never returns if it fires.
void Failpoint(std::string_view name);

}  // namespace streamcombiner::io

#define FAILPOINT(name) ::streamcombiner::io::Failpoint(name)

#endif  // STREAMCOMBINER_JOINER_IO_FAILPOINTS_H_
