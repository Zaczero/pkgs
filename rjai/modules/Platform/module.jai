// The compiler process, independent of workspace build options. Compare the
// language tags, not the output format: standalone objects may override OS.
HOST_OS  :: __Compiler_Host.OS;
HOST_CPU :: __Compiler_Host.CPU;
IS_CROSS :: OS != HOST_OS || CPU != HOST_CPU;
