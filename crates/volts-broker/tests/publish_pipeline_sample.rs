//! Publish pipeline attribution sampling (issue #9).

use volts_instrument::{
    finish_thread_histograms, PipelineSample, PublishPipelineStage, PublishPipelineTelemetry,
};

#[test]
fn pipeline_sample_records_stage_gaps() {
    std::env::set_var("VOLTS_PUBLISH_PIPELINE_SAMPLE", "1");
    let telem = PublishPipelineTelemetry::from_env();
    telem.bind_recording_gate();
    let mut sample =
        PipelineSample::begin("r1".into(), "orders".into(), Some("p1".into()), Some(1));
    sample.mark(PublishPipelineStage::FrameReceived);
    sample.mark(PublishPipelineStage::Authorization);
    sample.finish(&telem);
    let ledger = telem.take_ledger();
    assert_eq!(ledger.len(), 1);
    assert_eq!(ledger[0].rid, "r1");
    let hist = finish_thread_histograms();
    assert!(!hist.per_stage.is_empty());
    std::env::remove_var("VOLTS_PUBLISH_PIPELINE_SAMPLE");
}
