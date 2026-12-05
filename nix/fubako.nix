{
  lib,
  buildGoModule,
  version ? "dev",
  runTests ? false,
  testInputs ? [ ],
}:

buildGoModule {
  pname = if runTests then "fubako-tests" else "fubako";
  inherit version;

  src = lib.fileset.toSource {
    root = ../.;
    fileset = lib.fileset.unions [
      ../go.mod
      ../go.sum
      (lib.fileset.fileFilter (f: f.hasExt "go" || f.hasExt "sql") ../cmd)
      (lib.fileset.fileFilter (f: f.hasExt "go" || f.hasExt "sql") ../internal)
      (lib.fileset.maybeMissing ../internal/testdata)
    ];
  };

  vendorHash = "sha256-z8PUurQ96072bDv+TW9f47N01Y1EQfVvFwwamto7rvw=";

  env.CGO_ENABLED = 0;

  subPackages = lib.optionals (!runTests) [ "cmd/fubako" ];

  ldflags = [
    "-s"
    "-w"
    "-X main.version=${version}"
  ];

  doCheck = runTests;
  nativeCheckInputs = testInputs;

  meta = {
    description = "IMAP, LMTP and ManageSieve mail store on object storage";
    license = lib.licenses.mit;
    mainProgram = "fubako";
  };
}
