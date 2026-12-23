package io.github.rmansoor.ktra.compiler;

import io.github.rmansoor.ktra.ir.Diagnostic;
import io.github.rmansoor.ktra.ir.Node;

import java.util.List;
import java.util.Map;

/** Dispatches each Kettle step type to its converter. */
final class Steps {

    private final Ctx ctx;

    Steps(Vars vars, List<Diagnostic> diags, Map<String, KtrCompiler.StepInfo> steps) {
        this.ctx = new Ctx(vars, diags, steps);
    }

    /** Converts a step, or returns null after reporting why it cannot be converted. */
    Node convert(KtrCompiler.StepInfo s) {
        try {
            return switch (s.type()) {
                case "CsvInput" -> IoSteps.csvInput(ctx, s);
                case "TextFileOutput" -> IoSteps.textFileOutput(ctx, s);
                case "FilterRows" -> RowSteps.filterRows(ctx, s);
                case "SelectValues" -> RowSteps.selectValues(ctx, s);
                case "Calculator" -> RowSteps.calculator(ctx, s);
                case "SortRows" -> RowSteps.sortRows(ctx, s);
                case "GroupBy" -> AggSteps.groupBy(ctx, s);
                case "MergeJoin" -> AggSteps.mergeJoin(ctx, s);
                default -> {
                    ctx.error(s.name(), "Step type '" + s.type() + "' is not supported yet");
                    yield null;
                }
            };
        } catch (IllegalArgumentException | ConditionParser.Unsupported e) {
            ctx.error(s.name(), e.getMessage());
            return null;
        }
    }
}
