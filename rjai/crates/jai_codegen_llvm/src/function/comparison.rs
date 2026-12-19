//! Compare observable fields, not backing padding or inactive union arms.

use super::*;

impl<'m, 'ctx> FunctionBuilderState<'_, '_, '_, 'm, 'ctx> {
    pub(super) fn compare_aggregate(
        &mut self,
        op: CompareOp,
        ty: TypeId,
        left: &Value<'m, 'ctx>,
        right: &Value<'m, 'ctx>,
    ) -> Result<Value<'m, 'ctx>, CodegenError> {
        let ty = self.types.emitter.types.strip_distinct(ty);
        if matches!(
            self.types.emitter.types.get(ty),
            Some(Type::Primitive(PrimitiveType::String))
        ) {
            return self.compare_string(op, left, right);
        }
        if !matches!(op, CompareOp::Equal | CompareOp::NotEqual) {
            return Err(unsupported_type(
                ty,
                "aggregate ordering is not implemented in direct LLVM",
            ));
        }
        let equal = self.equal_values(ty, left, right)?;
        if op == CompareOp::Equal {
            return Ok(equal);
        }
        let one = self.module.const_int(equal.ty(), 1, false)?;
        self.binary(Bin::Xor, &equal, &one)
    }

    fn equal_values(
        &mut self,
        ty: TypeId,
        left: &Value<'m, 'ctx>,
        right: &Value<'m, 'ctx>,
    ) -> Result<Value<'m, 'ctx>, CodegenError> {
        let e = self.types.emitter;
        let ty = e.types.strip_distinct(ty);
        if !e.uses_aggregate_storage(ty)? {
            match left.ty().kind() {
                TypeKind::Float | TypeKind::Double => {
                    return Ok(self
                        .builder
                        .build_fcmp(Fp::OrderedEqual, left, right, c"")?);
                },
                TypeKind::Integer | TypeKind::Pointer => {
                    return Ok(self.builder.build_icmp(Ip::Equal, left, right, c"")?);
                },
                _ => {},
            }
        }
        match e.types.get(ty) {
            Some(Type::Primitive(PrimitiveType::String)) => {
                return self.compare_string(CompareOp::Equal, left, right);
            },
            Some(Type::ArrayView { .. } | Type::ResizableArray { .. }) => {
                let a = self.builder.build_extract_value(left, 0, c"")?;
                let b = self.builder.build_extract_value(right, 0, c"")?;
                let count = self.builder.build_icmp(Ip::Equal, &a, &b, c"")?;
                let a = self.builder.build_extract_value(left, 1, c"")?;
                let b = self.builder.build_extract_value(right, 1, c"")?;
                let address = self.builder.build_icmp(Ip::Equal, &a, &b, c"")?;
                return self.binary(Bin::And, &count, &address);
            },
            Some(Type::Primitive(PrimitiveType::Any)) => return self.equal_any(left, right),
            _ => {},
        }
        if e.uses_aggregate_storage(ty)? {
            return self.equal_storage(ty, left, right);
        }
        let left_slot = self.storage_slot(ty)?;
        let right_slot = self.storage_slot(ty)?;
        self.store(left, &left_slot, 1)?;
        self.store(right, &right_slot, 1)?;
        self.equal_storage(ty, &left_slot, &right_slot)
    }

    fn equal_storage(
        &mut self,
        ty: TypeId,
        left: &Value<'m, 'ctx>,
        right: &Value<'m, 'ctx>,
    ) -> Result<Value<'m, 'ctx>, CodegenError> {
        let e = self.types.emitter;
        let ty = e.types.strip_distinct(ty);
        if let Some(Type::FixedArray { length, element }) = e.types.get(ty) {
            return self.equal_array(*element, *length, left, right);
        }
        let definition = e
            .aggregate_definition(ty)
            .ok_or_else(|| unsupported_type(ty, "direct equality requires an aggregate layout"))?;
        let layout = e.layout_for(ty)?;
        if definition.key.kind == AggregateKind::Union {
            let tag = definition
                .union_tag
                .as_ref()
                .ok_or_else(|| unsupported_type(ty, "untagged union equality is undefined"))?;
            let tag_offset = layout
                .fields
                .iter()
                .find(|field| field.name == tag.name)
                .ok_or_else(|| invalid("union equality needs a tag offset"))?
                .offset;
            let lp = self.bytes_at(left, tag_offset)?;
            let rp = self.bytes_at(right, tag_offset)?;
            let tag_ty = self.types.ty(tag.ty)?;
            let a = self.load(tag_ty, &lp, 1)?;
            let b = self.load(tag_ty, &rp, 1)?;
            let same = self.builder.build_icmp(Ip::Equal, &a, &b, c"")?;
            let select = self
                .module
                .append_basic_block(self.native, "union.select")?;
            let reject = self
                .module
                .append_basic_block(self.native, "union.reject")?;
            let join = self.module.append_basic_block(self.native, "union.equal")?;
            self.builder.build_cond_br(&same, &select, &reject)?;
            self.builder.position_at_end(&reject)?;
            self.builder.build_br(&join)?;
            self.builder.position_at_end(&select)?;
            let members = definition
                .field_records()
                .map_err(|error| unsupported_type(ty, error.to_string()))?;
            let switch = self
                .builder
                .build_switch(&a, &reject, members.len() as u32)?;
            let mut arm_results = Vec::new();
            for member in members.iter().filter(|member| member.union_tag().is_some()) {
                let tag_bits = data_image::constant(
                    self.types,
                    self.module,
                    self.symbols,
                    tag.ty,
                    member.union_tag().expect("filtered union tag"),
                )?;
                let arm = self.module.append_basic_block(self.native, "union.arm")?;
                let end = self
                    .module
                    .append_basic_block(self.native, "union.arm.end")?;
                switch.add_case(&tag_bits, &arm)?;
                self.builder.position_at_end(&arm)?;
                let offset = layout
                    .fields
                    .iter()
                    .find(|field| field.name == member.name())
                    .ok_or_else(|| invalid("union payload has no layout"))?
                    .offset;
                let left = self.bytes_at(left, offset)?;
                let right = self.bytes_at(right, offset)?;
                let equal =
                    self.equal_field(e.aggregate_member_type(ty, member)?, &left, &right)?;
                self.builder.build_br(&end)?;
                self.builder.position_at_end(&end)?;
                self.builder.build_br(&join)?;
                arm_results.push((equal, end));
            }
            self.builder.position_at_end(&join)?;
            let bool_ty = self.types.int(1)?;
            let false_value = self.module.const_null(bool_ty)?;
            let phi = self.builder.build_phi(bool_ty, c"")?;
            phi.add_incoming(&[(&false_value, &reject)])?;
            for (value, block) in &arm_results {
                phi.add_incoming(&[(value, block)])?;
            }
            return Ok(phi);
        }
        if definition.key.kind != AggregateKind::Struct {
            return Err(unsupported_type(
                ty,
                "direct equality needs a struct or tagged union",
            ));
        }
        let mut equal = self.module.const_int(self.types.int(1)?, 1, false)?;
        for field in layout.physical_fields() {
            let member = definition
                .field_member_named(&field.name)
                .map_err(|error| unsupported_type(ty, error.to_string()))?
                .ok_or_else(|| invalid("aggregate equality layout has no member"))?;
            let a = self.bytes_at(left, field.offset)?;
            let b = self.bytes_at(right, field.offset)?;
            let field_equal = self.equal_field(e.aggregate_member_type(ty, member)?, &a, &b)?;
            equal = self.binary(Bin::And, &equal, &field_equal)?;
        }
        Ok(equal)
    }

    fn equal_field(
        &mut self,
        ty: TypeId,
        left: &Value<'m, 'ctx>,
        right: &Value<'m, 'ctx>,
    ) -> Result<Value<'m, 'ctx>, CodegenError> {
        if self.types.emitter.is_void_type(ty) {
            // Marker fields have no observable bytes to compare.
            return Ok(self.module.const_int(self.types.int(1)?, 1, false)?);
        }
        if self.types.emitter.uses_aggregate_storage(ty)? {
            return self.equal_storage(ty, left, right);
        }
        let native = self.types.ty(ty)?;
        let a = self.load(native, left, 1)?;
        let b = self.load(native, right, 1)?;
        self.equal_values(ty, &a, &b)
    }

    fn equal_array(
        &mut self,
        element: TypeId,
        length: u64,
        left: &Value<'m, 'ctx>,
        right: &Value<'m, 'ctx>,
    ) -> Result<Value<'m, 'ctx>, CodegenError> {
        let bool_ty = self.types.int(1)?;
        let yes = self.module.const_int(bool_ty, 1, false)?;
        if length == 0 {
            return Ok(yes);
        }
        let word = self.types.int(64)?;
        let zero = self.module.const_null(word)?;
        let one = self.module.const_int(word, 1, false)?;
        let limit = self.module.const_int(word, length, false)?;
        let first = self.module.append_basic_block(self.native, "array.first")?;
        let head = self.module.append_basic_block(self.native, "array.head")?;
        let compare = self
            .module
            .append_basic_block(self.native, "array.compare")?;
        let advance = self
            .module
            .append_basic_block(self.native, "array.advance")?;
        let unequal = self
            .module
            .append_basic_block(self.native, "array.unequal")?;
        let result = self
            .module
            .append_basic_block(self.native, "array.result")?;
        self.builder.build_br(&first)?;
        self.builder.position_at_end(&first)?;
        self.builder.build_br(&head)?;
        self.builder.position_at_end(&head)?;
        let index = self.builder.build_phi(word, c"")?;
        let done = self.builder.build_icmp(Ip::Equal, &index, &limit, c"")?;
        self.builder.build_cond_br(&done, &result, &compare)?;
        self.builder.position_at_end(&compare)?;
        let native = self.types.ty(element)?;
        let a = self.builder.build_gep2(native, left, &[&index], c"")?;
        let b = self.builder.build_gep2(native, right, &[&index], c"")?;
        let equal = self.equal_field(element, &a, &b)?;
        self.builder.build_cond_br(&equal, &advance, &unequal)?;
        self.builder.position_at_end(&advance)?;
        let next = self.binary(Bin::Add, &index, &one)?;
        self.builder.build_br(&head)?;
        index.add_incoming(&[(&zero, &first), (&next, &advance)])?;
        self.builder.position_at_end(&unequal)?;
        self.builder.build_br(&result)?;
        self.builder.position_at_end(&result)?;
        let no = self.module.const_null(bool_ty)?;
        let phi = self.builder.build_phi(bool_ty, c"")?;
        phi.add_incoming(&[(&yes, &head), (&no, &unequal)])?;
        Ok(phi)
    }

    fn equal_any(
        &mut self,
        left: &Value<'m, 'ctx>,
        right: &Value<'m, 'ctx>,
    ) -> Result<Value<'m, 'ctx>, CodegenError> {
        let a = self.builder.build_extract_value(left, 0, c"")?;
        let b = self.builder.build_extract_value(right, 0, c"")?;
        let same = self.builder.build_icmp(Ip::Equal, &a, &b, c"")?;
        let nil = self.module.const_null(a.ty())?;
        let nonempty = self.builder.build_icmp(Ip::NotEqual, &a, &nil, c"")?;
        let compare_bytes = self.binary(Bin::And, &same, &nonempty)?;
        let payload = self.module.append_basic_block(self.native, "any.payload")?;
        let identity = self
            .module
            .append_basic_block(self.native, "any.identity")?;
        let join = self.module.append_basic_block(self.native, "any.equal")?;
        self.builder
            .build_cond_br(&compare_bytes, &payload, &identity)?;
        self.builder.position_at_end(&identity)?;
        self.builder.build_br(&join)?;
        self.builder.position_at_end(&payload)?;
        let size = self.bytes_at(&a, 8)?;
        let size = self.load(self.types.int(64)?, &size, 8)?;
        let left = self.builder.build_extract_value(left, 1, c"")?;
        let right = self.builder.build_extract_value(right, 1, c"")?;
        let ordering = self.byte_order(&left, &right, &size)?;
        let equal = self.builder.build_icmp(
            Ip::Equal,
            &ordering,
            &self.module.const_null(ordering.ty())?,
            c"",
        )?;
        self.builder.build_br(&join)?;
        self.builder.position_at_end(&join)?;
        let phi = self.builder.build_phi(same.ty(), c"")?;
        phi.add_incoming(&[(&same, &identity), (&equal, &payload)])?;
        Ok(phi)
    }

    pub(super) fn compare_bytes(
        &mut self,
        lhs: ValueId,
        rhs: ValueId,
        count: ValueId,
    ) -> Result<Value<'m, 'ctx>, CodegenError> {
        let left = self.value(lhs)?;
        let right = self.value(rhs)?;
        let size = self.value(count)?;
        let start = self.builder.insertion_block()?;
        let inspect = self
            .module
            .append_basic_block(self.native, "bytes.compare")?;
        let end = self
            .module
            .append_basic_block(self.native, "bytes.result")?;
        let positive = self.builder.build_icmp(
            Ip::SignedGreater,
            &size,
            &self.module.const_null(size.ty())?,
            c"",
        )?;
        self.builder.build_cond_br(&positive, &inspect, &end)?;
        self.builder.position_at_end(&inspect)?;
        let order = self.byte_order(&left, &right, &size)?;
        // C promises only a sign, so truncating its int could turn a
        // difference into equality or reverse the ordering.
        let zero = self.module.const_null(order.ty())?;
        let less = self
            .builder
            .build_icmp(Ip::SignedLess, &order, &zero, c"")?;
        let greater = self
            .builder
            .build_icmp(Ip::SignedGreater, &order, &zero, c"")?;
        let short = self.types.int(16)?;
        let equal = self.module.const_null(short)?;
        let nonnegative = self.builder.build_select(
            &greater,
            &self.module.const_int(short, 1, false)?,
            &equal,
            c"",
        )?;
        let sign = self.builder.build_select(
            &less,
            &self.module.const_int(short, u64::MAX, false)?,
            &nonnegative,
            c"",
        )?;
        self.builder.build_br(&end)?;
        self.builder.position_at_end(&end)?;
        let result = self.builder.build_phi(short, c"")?;
        result.add_incoming(&[(&equal, &start), (&sign, &inspect)])?;
        Ok(result)
    }

    fn byte_order(
        &mut self,
        left: &Value<'m, 'ctx>,
        right: &Value<'m, 'ctx>,
        size: &Value<'m, 'ctx>,
    ) -> Result<Value<'m, 'ctx>, CodegenError> {
        let endpoint = &mut self.byte_comparison;
        let callee = match &endpoint.callee {
            Some(callee) => Rc::clone(callee),
            None => {
                let callee = Rc::new(memcmp_endpoint(self.types, self.module, endpoint.name)?);
                endpoint.callee = Some(Rc::clone(&callee));
                callee
            },
        };
        self.located_call(|builder| builder.call(&callee, &[left, right, size], ""))
    }

    fn compare_string(
        &mut self,
        op: CompareOp,
        left: &Value<'m, 'ctx>,
        right: &Value<'m, 'ctx>,
    ) -> Result<Value<'m, 'ctx>, CodegenError> {
        let count_a = self.builder.build_extract_value(left, 0, c"")?;
        let count_b = self.builder.build_extract_value(right, 0, c"")?;
        let (count_pred, byte_pred) = match op {
            CompareOp::Equal => (Ip::Equal, Ip::Equal),
            CompareOp::NotEqual => (Ip::NotEqual, Ip::NotEqual),
            CompareOp::Less => (Ip::UnsignedLess, Ip::SignedLess),
            CompareOp::LessEqual => (Ip::UnsignedLessEqual, Ip::SignedLessEqual),
            CompareOp::Greater => (Ip::UnsignedGreater, Ip::SignedGreater),
            CompareOp::GreaterEqual => (Ip::UnsignedGreaterEqual, Ip::SignedGreaterEqual),
        };
        let counts = self
            .builder
            .build_icmp(count_pred, &count_a, &count_b, c"")?;
        let zero = self.module.const_null(count_a.ty())?;
        let equality = matches!(op, CompareOp::Equal | CompareOp::NotEqual);
        let (limit, inspect) = if equality {
            let same = self
                .builder
                .build_icmp(Ip::Equal, &count_a, &count_b, c"")?;
            let nonempty = self
                .builder
                .build_icmp(Ip::NotEqual, &count_a, &zero, c"")?;
            (count_a, self.binary(Bin::And, &same, &nonempty)?)
        } else {
            let shorter = self
                .builder
                .build_icmp(Ip::UnsignedLess, &count_a, &count_b, c"")?;
            let limit = self
                .builder
                .build_select(&shorter, &count_a, &count_b, c"")?;
            let nonempty = self.builder.build_icmp(Ip::NotEqual, &limit, &zero, c"")?;
            (limit, nonempty)
        };
        let start = self.builder.insertion_block()?;
        let compare = self
            .module
            .append_basic_block(self.native, "string.bytes")?;
        let join = self
            .module
            .append_basic_block(self.native, "string.result")?;
        self.builder.build_cond_br(&inspect, &compare, &join)?;
        self.builder.position_at_end(&compare)?;
        let data_a = self.builder.build_extract_value(left, 1, c"")?;
        let data_b = self.builder.build_extract_value(right, 1, c"")?;
        let order = self.byte_order(&data_a, &data_b, &limit)?;
        let zero = self.module.const_null(order.ty())?;
        let bytes = self.builder.build_icmp(byte_pred, &order, &zero, c"")?;
        let result = if equality {
            bytes
        } else {
            let prefix_equal = self.builder.build_icmp(Ip::Equal, &order, &zero, c"")?;
            self.builder
                .build_select(&prefix_equal, &counts, &bytes, c"")?
        };
        self.builder.build_br(&join)?;
        self.builder.position_at_end(&join)?;
        let phi = self.builder.build_phi(counts.ty(), c"")?;
        phi.add_incoming(&[(&counts, &start), (&result, &compare)])?;
        Ok(phi)
    }
}

pub(crate) fn memcmp_endpoint<'m, 'ctx>(
    types: &TypeCache<'_, '_, 'ctx>,
    module: &'m Module<'ctx>,
    name: &str,
) -> Result<LlFunction<'m, 'ctx>, CodegenError> {
    let ptr = types.ptr()?;
    let word = types.int(64)?;
    let int = types.int(32)?;
    let byte = types.int(8)?;
    let signature = types.context.function_type(int, &[ptr, ptr, word], false)?;
    let f = module.add_function(name, &signature)?;
    // Only the compiler-selected libc endpoint has builtin semantics.
    // An authored memcmp keeps nobuiltin and selects the private helper here.
    if name == "memcmp" {
        return Ok(f);
    }
    f.as_value()?.set_linkage(Linkage::Internal)?;
    abi::target_definition_attributes(types.emitter, &f)?;
    let left = f.parameter(0)?;
    let right = f.parameter(1)?;
    let count = f.parameter(2)?;
    let entry = module.append_basic_block(&f, "entry")?;
    let probe = module.append_basic_block(&f, "probe")?;
    let compare = module.append_basic_block(&f, "compare")?;
    let equal = module.append_basic_block(&f, "equal")?;
    let different = module.append_basic_block(&f, "different")?;
    let advance = module.append_basic_block(&f, "advance")?;
    let mut b = module.builder()?;
    b.position_at_end(&entry)?;
    b.build_br(&probe)?;
    b.position_at_end(&probe)?;
    let index = b.build_phi(word, c"")?;
    let end = b.build_icmp(Ip::Equal, &count, &index, c"")?;
    b.build_cond_br(&end, &equal, &compare)?;
    b.position_at_end(&compare)?;
    let lp = b.build_gep2(byte, &left, &[&index], c"")?;
    let rp = b.build_gep2(byte, &right, &[&index], c"")?;
    let l = b.build_load2(byte, &lp, c"")?;
    let r = b.build_load2(byte, &rp, c"")?;
    let same = b.build_icmp(Ip::Equal, &l, &r, c"")?;
    b.build_cond_br(&same, &advance, &different)?;
    b.position_at_end(&advance)?;
    let one = module.const_int(word, 1, false)?;
    let next = b.build_binary(Bin::Add, &index, &one, IntegerFlags::default(), c"")?;
    b.build_br(&probe)?;
    index.add_incoming(&[(&module.const_null(word)?, &entry), (&next, &advance)])?;
    b.position_at_end(&different)?;
    let less = b.build_icmp(Ip::UnsignedLess, &l, &r, c"")?;
    let result = b.build_select(
        &less,
        &module.const_int(int, u64::MAX, false)?,
        &module.const_int(int, 1, false)?,
        c"",
    )?;
    b.build_ret(&result)?;
    b.position_at_end(&equal)?;
    b.build_ret(&module.const_null(int)?)?;
    Ok(f)
}
