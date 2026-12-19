//! A live frame borrows the incoming Context's trace slot until procedure exit.
//! Procedure metadata, unlike the linked node, survives the call.

use jai_vm::{DataImageValue, DataImageValueKind, Value};

use super::*;

impl Body<'_, '_, '_> {
    fn trace_field(&mut self, place: PlaceId, ty: TypeId, name: &str) -> Result<(PlaceId, TypeId)> {
        let index = self
            .work
            .bridge
            .named_field(ty, name)?
            .ok_or(LowerError::InvalidInput(
                "incomplete Preload stack trace schema",
            ))?;
        self.field(place, ty, index)
    }

    pub(super) fn push_trace_frame(
        &mut self,
        name: &str,
        signature: ProcSigId,
        order: crate::BodyOrder,
    ) -> Result<()> {
        let base_ty = self.work.bridge.context_base()?;
        let Some(index) = self.work.bridge.named_field(base_ty, "stack_trace")? else {
            return Ok(());
        };
        let previous = self.builder.last_instruction();
        let (ctx, ty) = self.active_context_place()?;
        let (base, base_ty) = self.field(ctx, ty, 0)?;
        let (head, node_ptr) = self.field(base, base_ty, index)?;
        let pool = self.work.bridge.inputs.pool;
        let TypeView::Pointer { pointee: node_ty } = pool.type_view(node_ptr) else {
            return Err(invalid("stack_trace is not a pointer"));
        };
        let block = self.here()?;
        let parent = self.builder.append_load(block, head, None)?;
        let node = self.stack(node_ty)?;
        let (next, _) = self.trace_field(node, node_ty, "next")?;
        let (info, info_ptr) = self.trace_field(node, node_ty, "info")?;
        let (depth, _) = self.trace_field(node, node_ty, "call_depth")?;
        let (hash, _) = self.trace_field(node, node_ty, "hash")?;
        let (line, _) = self.trace_field(node, node_ty, "line_number")?;
        let position = self.source_position(order.start);
        let record = self.trace_record(info_ptr, name, order, position)?;
        self.builder.append_store(block, info, record, None)?;
        self.builder.append_store(block, next, parent, None)?;
        // Select a valid predecessor before dereferencing. For a root the new
        // node itself supplies the zero depth and initial FNV offset basis.
        for (place, ty, n) in [
            (depth, TypeId::U32, 0u64),
            (hash, TypeId::U64, 14_695_981_039_346_656_037),
        ] {
            let value = self.raw_constant(ty, ConstantValue::Integer(n.into()))?;
            self.builder.append_store(block, place, value, None)?;
        }
        let initial_line = self.raw_constant(
            TypeId::U32,
            ConstantValue::Integer((u64::from(position.line) + 1).into()),
        )?;
        self.builder
            .append_trace_line_initialization(block, line, initial_line)?;
        let null = self.raw_constant(node_ptr, ConstantValue::Null)?;
        let bool_ty = self.work.bridge.ty(TypeId::BOOL)?;
        let has_parent =
            self.builder
                .append_compare(block, bool_ty, parent, null, CompareOp::NotEqual, None)?;
        let ptr = self.work.bridge.ty(node_ptr)?;
        let address = self.builder.append_address_of(block, ptr, node, None)?;
        let predecessor = self
            .builder
            .append_select(block, ptr, has_parent, parent, address, None)?;
        let ty = self.work.bridge.ty(node_ty)?;
        let align = self.alignment(node_ty)?;
        let predecessor =
            self.builder
                .append_project_dereference(block, predecessor, ty, align, None)?;
        let mut inherited = |field| -> Result<_> {
            let (place, _) = self.trace_field(predecessor, node_ty, field)?;
            Ok(self.builder.append_load(block, place, None)?)
        };
        let prev_depth = inherited("call_depth")?;
        let prev_hash = inherited("hash")?;
        let prev_line = inherited("line_number")?;
        let one = self.raw_constant(TypeId::U32, ConstantValue::Integer(1.into()))?;
        let u32_ty = self.work.bridge.ty(TypeId::U32)?;
        let count = self.builder.append_binary(
            block,
            u32_ty,
            prev_depth,
            one,
            BinaryOp::Add,
            OverflowMode::Wrapping,
            None,
        )?;
        let ty = self.work.bridge.ty(TypeId::U64)?;
        let function = self.function_ref(
            self.frame.checked.proc,
            pool.intern_type(TypeView::Procedure(signature)),
        )?;
        let bits = self
            .builder
            .append_cast(block, ty, function, CastKind::Pointer, None)?;
        let mixed = self.builder.append_binary(
            block,
            ty,
            prev_hash,
            bits,
            BinaryOp::Xor,
            OverflowMode::Wrapping,
            None,
        )?;
        let prime = self.raw_constant(
            TypeId::U64,
            ConstantValue::Integer(1_099_511_628_211u64.into()),
        )?;
        let mixed = self.builder.append_binary(
            block,
            ty,
            mixed,
            prime,
            BinaryOp::Mul,
            OverflowMode::Wrapping,
            None,
        )?;
        for (place, value) in [
            (line, prev_line),
            (depth, count),
            (hash, mixed),
            (head, address),
        ] {
            self.builder.append_store(block, place, value, None)?;
        }
        self.frame
            .cleanups
            .push(Cleanup::RestoreTrace(head, parent));
        self.trace_line = Some(line);
        self.builder.mark_stack_trace_since(previous);
        Ok(())
    }

    fn trace_record(
        &mut self,
        info_ptr: TypeId,
        name: &str,
        order: crate::BodyOrder,
        position: jai_base::LinePosition,
    ) -> Result<ValueId> {
        let pool = self.work.bridge.inputs.pool;
        let TypeView::Pointer { pointee: info_ty } = pool.type_view(info_ptr) else {
            return Err(invalid("stack trace info is not a pointer"));
        };
        let location = self.work.bridge.abi_type(AbiType::CallerLocation)?;

        let path = self
            .work
            .bridge
            .inputs
            .facts
            .source_path(order.file)
            .ok_or(LowerError::InvalidInput(
                "no procedure source for stack trace",
            ))?;
        let text = |s: &[u8]| Value::String(s.into());
        let int = |i: u32| Value::Integer(u64::from(i).into());
        let location = crate::type_info::record_value(self.work.bridge.ty(location)?, [
            (
                "fully_pathed_filename",
                text(path.as_os_str().as_encoded_bytes()),
            ),
            ("line_number", int(position.line + 1)),
            ("character_number", int(position.column + 1)),
        ]);
        let selected = self.work.select(FacetKey::Body(
            self.frame.checked.proc,
            self.frame.checked.revision,
        ))?;
        let callable = self
            .key
            .callable_identity()
            .ok_or(LowerError::InvalidInput(
                "trace frame lacks a callable identity",
            ))?;
        let symbol = format!("{}.trace", selected.name);
        let symbol = if self.work.stage() == ExecutableStage::CompileTime {
            crate::ctfe_global_symbol(self.work.bridge.inputs.execution_owner, &symbol)
        } else {
            symbol
        };
        let info_ty = self.work.bridge.ty(info_ty)?;
        let address = Value::FunctionRef {
            symbol: selected.name,
            callable: Box::new(callable.clone()),
            // The public field is an opaque *void, not an indirect-call capability.
            signature: None,
        };
        self.work.trace_records.push(DataImageValue {
            symbol: symbol.clone(),
            ty: info_ty,
            value: crate::type_info::record_value(info_ty, [
                ("name", text(name.as_bytes())),
                ("location", location),
                ("procedure_address", address),
            ]),
            kind: DataImageValueKind::Plain,
        });
        self.work.graph.add_root(selected.key.clone());
        self.work
            .global_targets
            .push((callable, jai_jir::NativeFunctionTarget::Body(selected.key)));
        self.raw_constant(info_ptr, ConstantValue::DataPointer {
            target: symbol,
            addend: jai_semantic_model::ByteAddend::zero(),
        })
    }

    pub(super) fn source_position(&mut self, offset: u32) -> jai_base::LinePosition {
        if let Some(source) = self.frame.source {
            return self
                .builder
                .operation_source(source)
                .source
                .lines
                .position(offset);
        }
        let ir = self.frame.ir;
        self.work
            .source_lines
            .entry(ir.file())
            .or_insert_with(|| jai_base::LineIndex::new(ir.source()))
            .position(offset)
    }

    pub(super) fn trace_callsite(&mut self, expr: LocalExprId) -> Result<()> {
        if let Some(line) = self.trace_line {
            let previous = self.builder.last_instruction();
            let number = self.frame.trace_line.map_or_else(
                || {
                    self.source_position(self.frame.ir.expr_span(expr).start)
                        .line
                        + 1
                },
                std::num::NonZeroU32::get,
            );
            let value = self.raw_constant(TypeId::U32, ConstantValue::Integer(number.into()))?;
            self.store_trace_slot(line, value, previous)?;
        }
        Ok(())
    }
    /// Store the line or restored trace head, retaining the original JIR PC.
    pub(super) fn store_trace_slot(
        &mut self,
        place: PlaceId,
        value: ValueId,
        previous: Option<jai_jir::InstId>,
    ) -> Result<()> {
        self.builder
            .append_store(self.here()?, place, value, None)?;
        self.builder.mark_stack_trace_since(previous);
        Ok(())
    }
}
