package io.github.mananmonga.bullseye.internal;

import java.util.List;
import org.apache.flink.annotation.Internal;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.streaming.api.operators.TimestampedCollector;
import org.apache.flink.streaming.api.operators.co.CoBroadcastWithNonKeyedOperator;

/**
 * Hosts {@link BullseyeGate} and adds what a {@code BroadcastProcessFunction} cannot express: a
 * chance to emit when the inputs are finished. Without it, records still buffered when a bounded
 * job ends (or on stop-with-drain) are silently lost.
 */
@Internal
public final class BullseyeGateOperator<T> extends CoBroadcastWithNonKeyedOperator<T, LaneReady, T> {

    private static final long serialVersionUID = 1L;

    private final BullseyeGate<T> gate;

    public BullseyeGateOperator(BullseyeGate<T> gate) {
        super(gate, List.<MapStateDescriptor<?, ?>>of(BullseyeGate.READY_STATE));
        this.gate = gate;
    }

    @Override
    public void finish() throws Exception {
        TimestampedCollector<T> out = new TimestampedCollector<>(output);
        gate.flush(getOperatorStateBackend().getBroadcastState(BullseyeGate.READY_STATE), out);
        super.finish();
    }
}
