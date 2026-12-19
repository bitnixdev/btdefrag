{
  runCommand,
  grpcurl,
}:
runCommand "btdefrag-lab" {} ''
  dir=$out/share/btdefrag-lab
  mkdir -p "$dir"
  cp ${../../lab/run.ts} "$dir/run.ts"
  cp ${../../lab/verify.ts} "$dir/verify.ts"
  cp ${../../lab/tracker.ts} "$dir/tracker.ts"
  cp ${../../lab/peers.ts} "$dir/peers.ts"
  cp ${../../btdefrag-proto/proto/btdefrag.proto} "$dir/btdefrag.proto"
  ${grpcurl}/bin/grpcurl -import-path "$dir" -proto btdefrag.proto list btdefrag.BtDefrag
''
