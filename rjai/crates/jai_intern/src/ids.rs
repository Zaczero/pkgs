//! Workspace-local handles. Numerical identity is neither lexical nor source order.

use jai_core::define_index;

define_index!(pub struct TypeId, unordered);
define_index!(pub struct ConstId, unordered);
define_index!(pub struct NominalId, unordered);
define_index!(pub struct TypePackId, unordered);
define_index!(pub struct ExtentId, unordered);
define_index!(pub struct TemplateId, unordered);
define_index!(pub struct PolyArgsId, unordered);
define_index!(pub struct ModifyInputsId, unordered);
define_index!(pub struct ModuleKeyId, unordered);
define_index!(pub struct LayoutId, unordered);
define_index!(pub struct ProcSigId, unordered);
define_index!(pub struct SyntaxContextId, unordered);

// The workspace, not the pool, owns these slots. Constants intern their identity.
define_index!(pub struct DefId, unordered);
define_index!(pub struct ProcId, unordered);
define_index!(pub struct CodeId, unordered);
