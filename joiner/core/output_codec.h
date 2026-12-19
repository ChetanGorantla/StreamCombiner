#ifndef STREAMCOMBINER_JOINER_CORE_OUTPUT_CODEC_H_
#define STREAMCOMBINER_JOINER_CORE_OUTPUT_CODEC_H_

#include <string>
#include <string_view>

#include "core/batcher.h"
#include "core/types.h"

namespace streamcombiner {

// Upper-snake status names used in output files (docs/DECISIONS.md D-013).
std::string_view StatusName(Status s);

// Appends one record line (with trailing '\n') in the exact field order of
// HANDOFF.md 4.7.
void AppendRecordLine(const OutRecord& r, std::string* out);

// Appends the BATCH_SUMMARY line for `b`.
void AppendSummaryLine(const Batch& b, std::string* out);

// The full object body: one line per record, then the summary line. A
// hand-rolled encoder, byte-deterministic by construction: fixed field order,
// integers only, lowercase hex ids, no whitespace, '\n' line endings.
std::string EncodeBatchFile(const Batch& b);

// {run_id}/output/{output_version}/p{partition:03d}/
//   b{batch_seq:010d}_i{start_imp_offset}_c{start_click_offset}.jsonl
std::string OutputObjectKey(std::string_view run_id,
                            std::string_view output_version, const Batch& b);

}  // namespace streamcombiner

#endif  // STREAMCOMBINER_JOINER_CORE_OUTPUT_CODEC_H_
