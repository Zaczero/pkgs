// Development staging and source checkouts do not supply a binding parser.
// Release staging replaces this input with the paths it publishes, relative
// to compiler home. A selected parser and its resources travel together.
#scope_module

PACKAGED_PARSER :: Packaged_Parser.{};
