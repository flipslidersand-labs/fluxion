# 分析: fluxion

- 更新日: 2026-12-27
- 対象: `e9e999a`
- 結論: 良い点は、実行制限のデモと配布の仕組みがそろっていること。弱点は、初回リリースがまだで、ビルドせずに試せないこと。

このファイルは、改修の前に読む指針と問題点の一覧です。数字の推移は [metrics.csv](metrics.csv)、リポの概要は [README](../README.md) にあります。コードは動かしていません。書いてあるのは、リポの中身と GitHub の記録から言えることだけです。

## 指針

- タグ(`v*`)の push と Release の公開は、人の合意を取ってから行う。`.github/workflows/release.yml` はタグの push で draft Release を作る。手元でビルドしたバイナリは配らない(同ファイル冒頭の方針)。
- `crates/fluxion-host` を直したら、`ci.yml` の `e2e` ジョブの結果まで見る。`build-test` ジョブの `cargo test` は `fluxion-host` を含まない。手元で同じ試験をするには、先に `components/` の Wasm をビルドする。
- 利用者に見える変更は、同じ PR で `CHANGELOG.md` の `[Unreleased]` に足す(`README.md` の決まり)。

## 観点別の評価

| 観点 | 評価 | 根拠 |
|---|---|---|
| 配布 | 悪い | `git tag` は 0 件、`gh release list` も 0 件。`release.yml` はあるが、README の「ビルド済みパッケージ」の手順は、最初のリリースまで使えない(R1) |
| 保守性 | 注意 | `crates/fluxion-host/src/scheduler.rs` が 4407 行。うち 2016 行目以降の 2392 行はテストで、本体の約 2000 行にも実行・再試行・ワーカー選びが同居する(R2) |
| 文書 | 注意 | `README.md` は、サブコマンド 17 個のうち 5 個の使い方が無く、ファイル名と Issue 番号にも今のリポと合わない箇所がある(R3) |

残すか、まとめるか、archive するかの判断材料(ここでは決めない)。

- 残す材料: Rust の 4 クレートとテストがそろい、README は `Release type: library` としている。`Deny` の定期実行は 2026-12-21 も動いている。配布の残りはタグと公開が中心(#1)。
- まとめる材料: まとめ先の候補は、このリポの中身からは分からない(未確認)。
- archive の材料: 最後のコミットは 2026-11-23。リリースは 0 件。
- 決めるのに要る事実: 外の人に使ってもらう予定があるか。利用者がいるかは未確認。

## 改善点

### R1 初回リリース 0.1.0 を出す

- 優先: 高
- 観点: 配布
- 状態: 未着手
- 根拠: タグも Release も 0 件。#1 のコメントには 2026-11-01 の試走が成功した記録があるが、その後の 2026-11-23 に依存が更新されている(PR #14)。更新後の試走は未確認。#19 は release-please の試行で、PR #20 はマージされずに閉じている
- 直し方: `release.yml` を `workflow_dispatch` で試走し、成功を確かめる。次に人の合意を取り、タグ `v0.1.0` を手で付けるか、#19 の release-please で出すかを決める。公開は人が行う。公開後に `CHANGELOG.md` の `[Unreleased]` を 0.1.0 の節にする(#21)
- 完了条件: `gh release list` に公開済みの `v0.1.0` があり、`.tar.gz` と `.sha256` が付く。`sha256sum -c` が通る
- Issue: #1(関連 #19・#21)

### R2 `scheduler.rs` を分ける

- 優先: 中
- 観点: 保守性
- 状態: 未着手
- 根拠: `wc -l` で 4407 行。`#[cfg(test)]` は 2016 行目から。本体には `run_inner`・`retry_inner`・`execute` と、ワーカー選び(`resolve_workers`・`pick_weighted`・`pick_least_conn`・`run_with_failover`)が並ぶ
- 直し方: まずテストを `scheduler/tests.rs` へ移すだけの PR を出す。ワーカー選びを `scheduler/workers.rs` へ移すのは次の PR にする。どちらも動きは変えず、公開している関数の名前は保つ
- 完了条件: `scheduler.rs` が 2100 行以下になる。CI の `e2e` と `clippy` が通り、テストの件数が移す前と同じ
- Issue: なし

### R3 README を今のリポに合わせる

- 優先: 低
- 観点: 文書
- 状態: 未着手
- 根拠: `crates/fluxion-cli/src/main.rs` の `bench`・`dot`・`worker`・`serve`・`schedule` は、README に使い方が無い。README は `mcp.json` と書くが、追跡されているのは `mcp.json.example`。ディレクトリ構成に `crates/fluxion-worker` が無い。README の `#122`・`#387`・`#392`・`#393`・`#412`・`#413` は、今のリポの番号(2026-12-27 に見た一覧では 23 まで)に無い
- 直し方: `README.md` だけを直す。5 個のサブコマンドを CLI の節に足し、ファイル名とディレクトリ構成を合わせる。たどれない番号は消す
- 完了条件: `fluxion --help` に出る各サブコマンドが README にある。README のディレクトリ構成のパスがすべて `git ls-files` で見つかる。今のリポに無い番号の参照が 0 件
- Issue: なし
