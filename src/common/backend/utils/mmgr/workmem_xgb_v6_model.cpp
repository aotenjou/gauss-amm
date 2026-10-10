/* Stub for the v6 XGBoost workmem predictor.
 *
 * The feature-schema side (MemTuneWorkMemFeaturesV6 and
 * memtune_xgb_v6_features_to_array) is already usable by the native AMM
 * feature collector.  The trained tree arrays are emitted by
 * model-data/scripts/export_xgb_model_cpp.py and replace this file once the
 * v6 model has been trained; until then prediction deliberately fails so the
 * caller can fall back to the deployed v5 model.
 */
#include "postgres.h"
#include "utils/atomic.h"
#include "utils/timestamp.h"
#include "storage/buf/bufmgr.h"
#include "storage/gs_amm.h"
#include "utils/workmem_xgb_v6_model.h"
#include <math.h>

void memtune_xgb_v6_features_to_array(const MemTuneWorkMemFeaturesV6 *features,
    double output[MEMTUNE_XGB_V6_FEATURE_COUNT])
{
    const double values[MEMTUNE_XGB_V6_FEATURE_COUNT] = {
        features->hash_join_nodes,
        features->sort_nodes,
        features->aggregate_nodes,
        features->window_nodes,
        features->max_plan_rows_log10,
        features->max_plan_width,
        features->total_cost,
        features->plan_node_count,
        features->total_plan_bytes_log1p,
        features->max_node_bytes_log1p,
        features->involved_table_total_size_mb,
        features->involved_index_total_size_mb,
        features->table_count,
        features->sort_input_rows,
        features->sort_tuple_width,
        features->sort_input_bytes,
        features->hash_join_input_rows_max,
        features->hash_join_input_bytes_max,
        features->hash_join_tuple_width_max,
        features->aggregate_group_count_max,
        features->aggregate_input_rows_max,
        features->aggregate_input_bytes_max,
        features->window_input_bytes_max,
        features->sort_key_count,
        features->total_cost_log1p,
        features->table_size_log1p,
        features->index_size_log1p
    };
    int index;

    for (index = 0; index < MEMTUNE_XGB_V6_FEATURE_COUNT; ++index)
        output[index] = isfinite(values[index]) ? values[index] : 0.0;
}

MemTuneXgbV6Prediction memtune_predict_xgb_v6(const double input[MEMTUNE_XGB_V6_FEATURE_COUNT])
{
    MemTuneXgbV6Prediction result;

    (void)input;
    result.cache_mb = NAN;
    result.one_pass_mb = NAN;
    result.multi_pass_mb = NAN;
    result.model_version = MEMTUNE_XGB_V6_MODEL_VERSION;
    result.leaf_id = 0;
    return result;
}

bool GsWorkmemXgbV6PredictDetail(const double features[MEMTUNE_XGB_V6_FEATURE_COUNT],
    GsAmmDtreeDetail *detail)
{
    (void)features;
    (void)detail;
    return false;
}
