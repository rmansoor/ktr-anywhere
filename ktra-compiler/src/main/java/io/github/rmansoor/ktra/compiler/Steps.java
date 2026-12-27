// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.compiler;

import io.github.rmansoor.ktra.ir.Diagnostic;
import io.github.rmansoor.ktra.ir.Node;

import java.util.List;
import java.util.Map;

/** Dispatches each Kettle step type to its converter. */
final class Steps {

    private final Ctx ctx;

    Steps(Vars vars, List<Diagnostic> diags, Map<String, KtrCompiler.StepInfo> steps, CompileOptions options,
          Map<String, Ctx.Conn> connections) {
        this.ctx = new Ctx(vars, diags, steps, options, connections);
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
                case "KafkaConsumerInput" -> KafkaSteps.consumer(ctx, s);
                case "KafkaProducerOutput" -> KafkaSteps.producer(ctx, s);
                case "TableInput" -> TableSteps.tableInput(ctx, s);
                case "TableOutput" -> TableSteps.tableOutput(ctx, s);
                case "InsertUpdate" -> TableSteps.insertUpdate(ctx, s);
                case "DBLookup" -> TableSteps.dbLookup(ctx, s);
                case "TextFileInput" -> IoSteps.textFileInput(ctx, s);
                case "Dummy" -> MoreSteps.dummy(ctx, s);
                case "Constant" -> MoreSteps.constant(ctx, s);
                case "RowGenerator" -> MoreSteps.rowGenerator(ctx, s);
                case "Sequence" -> MoreSteps.sequence(ctx, s);
                case "IfNull" -> MoreSteps.ifNull(ctx, s);
                case "ValueMapper" -> MoreSteps.valueMapper(ctx, s);
                case "StringOperations" -> MoreSteps.stringOperations(ctx, s);
                case "ReplaceString" -> MoreSteps.replaceString(ctx, s);
                case "Append" -> MoreSteps.append(ctx, s);
                case "StreamLookup" -> MoreSteps.streamLookup(ctx, s);
                case "ConcatFields" -> MoreSteps.concatFields(ctx, s);
                case "SwitchCase" -> MoreSteps.switchCase(ctx, s);
                case "Unique" -> MoreSteps.uniqueRows(ctx, s);
                case "NumberRange" -> MoreSteps.numberRange(ctx, s);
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
