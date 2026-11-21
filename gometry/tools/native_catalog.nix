# Compose the privately staged component roots as typed Nix inputs. The output
# references keep every component available through this catalog's out-link.
{
  request,
  pkgs ? import <nixpkgs> { },
}:
let
  plan = builtins.fromJSON (builtins.readFile request);
  components = builtins.mapAttrs (
    _: component:
    if component ? stage then
      removeAttrs component [ "stage" ]
      // {
        root = builtins.path {
          name = baseNameOf component.stage;
          path = component.stage;
        };
      }
    else
      component // { root = builtins.storePath component.root; }
  ) plan.components;
  catalog = builtins.toJSON (plan // { inherit components; });
in
pkgs.runCommandLocal "gometry-native-${plan.matrix.compiler}-catalog" { inherit catalog; } ''
  mkdir "$out"
  ${pkgs.lib.concatStringsSep "\n" (
    pkgs.lib.mapAttrsToList (
      name: component: "ln -s ${pkgs.lib.escapeShellArg component.root} \"$out/${name}\""
    ) components
  )}
  printf '%s\n' "$catalog" > "$out/catalog.json"
''
