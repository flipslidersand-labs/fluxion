window.BENCHMARK_DATA = {
  "lastUpdate": 1798702379738,
  "repoUrl": "https://github.com/flipslidersand-labs/fluxion",
  "entries": {
    "Benchmark": [
      {
        "commit": {
          "author": {
            "email": "205122478+flipslidersand@users.noreply.github.com",
            "name": "flipslidersand",
            "username": "flipslidersand"
          },
          "committer": {
            "email": "205122478+flipslidersand@users.noreply.github.com",
            "name": "flipslidersand",
            "username": "flipslidersand"
          },
          "distinct": true,
          "id": "68d87675ec7614ca62fe4d2e04553672195ecfc4",
          "message": "docs: fix repository links",
          "timestamp": "2026-10-31T18:48:32+09:00",
          "tree_id": "b964433d424729d01d8161656c45521063cab623",
          "url": "https://github.com/flipslidersand-labs/fluxion/commit/68d87675ec7614ca62fe4d2e04553672195ecfc4"
        },
        "date": 1793442129441,
        "tool": "cargo",
        "benches": [
          {
            "name": "cache/load_hit",
            "value": 1235809,
            "range": "± 112288",
            "unit": "ns/iter"
          },
          {
            "name": "cache/store_cold",
            "value": 31151829,
            "range": "± 3089714",
            "unit": "ns/iter"
          },
          {
            "name": "dag_build/50",
            "value": 20320,
            "range": "± 489",
            "unit": "ns/iter"
          },
          {
            "name": "dag_build/200",
            "value": 81766,
            "range": "± 1608",
            "unit": "ns/iter"
          },
          {
            "name": "run_component/hello_warm_cache",
            "value": 1263406,
            "range": "± 24779",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/sequential/1",
            "value": 5719621,
            "range": "± 577474",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/parallel/1",
            "value": 5358566,
            "range": "± 319387",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/sequential/3",
            "value": 12967259,
            "range": "± 514077",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/parallel/3",
            "value": 10334154,
            "range": "± 494718",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/sequential/5",
            "value": 21208109,
            "range": "± 1158835",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/parallel/5",
            "value": 15671744,
            "range": "± 587801",
            "unit": "ns/iter"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "yukihanastudy@gmail.com",
            "name": "flipslidersand",
            "username": "flipslidersand"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "ba1cdcbd4a43d6d190ad923c4fa7882c1047240f",
          "message": "test: fire_due_schedules の claim テストを分の境界で不安定にしない (#3) (#4)\n\ncron を毎分(\"0 * * * * *\")から毎年 1 月 1 日(\"0 0 0 1 1 *\")に変える。\nclaim 後の next_run_at が数か月先になり、テスト中に分を跨いでも再び due にならない。\nCI で 10:22:00.08Z(分の境界)に失敗したことが根拠。\n\nCo-authored-by: flipslidersand <205122478+flipslidersand@users.noreply.github.com>\nCo-authored-by: Claude Sonnet 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-10-31T19:37:30+09:00",
          "tree_id": "8c5b691698649b150c05c4d85adda2ddc5dc78b4",
          "url": "https://github.com/flipslidersand-labs/fluxion/commit/ba1cdcbd4a43d6d190ad923c4fa7882c1047240f"
        },
        "date": 1793443294122,
        "tool": "cargo",
        "benches": [
          {
            "name": "cache/load_hit",
            "value": 2103478,
            "range": "± 10427",
            "unit": "ns/iter"
          },
          {
            "name": "cache/store_cold",
            "value": 53196091,
            "range": "± 1004284",
            "unit": "ns/iter"
          },
          {
            "name": "dag_build/50",
            "value": 32695,
            "range": "± 155",
            "unit": "ns/iter"
          },
          {
            "name": "dag_build/200",
            "value": 130625,
            "range": "± 1380",
            "unit": "ns/iter"
          },
          {
            "name": "run_component/hello_warm_cache",
            "value": 2203703,
            "range": "± 10026",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/sequential/1",
            "value": 5973118,
            "range": "± 106350",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/parallel/1",
            "value": 6010940,
            "range": "± 153041",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/sequential/3",
            "value": 14636761,
            "range": "± 355899",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/parallel/3",
            "value": 10702759,
            "range": "± 478836",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/sequential/5",
            "value": 24733948,
            "range": "± 592149",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/parallel/5",
            "value": 15785175,
            "range": "± 376374",
            "unit": "ns/iter"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "yukihanastudy@gmail.com",
            "name": "flipslidersand",
            "username": "flipslidersand"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "5d3888095832a3401f5bc983dfaf7f9a59e9f941",
          "message": "feat: Release workflow を追加する(事前ビルド済みバイナリ + デモ用 Wasm) (#1) (#2)\n\nタグ(v*) push で CI ビルド → パス混入検査 → draft Release を作成。\nworkflow_dispatch は artifact のみ(Release は作らない)。\n手元ビルドは /home/<user> が 1,000 箇所超埋め込まれるため、CI で\n--remap-path-prefix を付けてビルドし、残っていれば失敗させる。\n\nCo-authored-by: flipslidersand <205122478+flipslidersand@users.noreply.github.com>\nCo-authored-by: Claude Sonnet 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-10-31T19:52:53+09:00",
          "tree_id": "008ed60cbc7fdec1ea535d5065d306bb0e74d20f",
          "url": "https://github.com/flipslidersand-labs/fluxion/commit/5d3888095832a3401f5bc983dfaf7f9a59e9f941"
        },
        "date": 1793444203967,
        "tool": "cargo",
        "benches": [
          {
            "name": "cache/load_hit",
            "value": 1245789,
            "range": "± 16760",
            "unit": "ns/iter"
          },
          {
            "name": "cache/store_cold",
            "value": 27739138,
            "range": "± 831081",
            "unit": "ns/iter"
          },
          {
            "name": "dag_build/50",
            "value": 20043,
            "range": "± 240",
            "unit": "ns/iter"
          },
          {
            "name": "dag_build/200",
            "value": 81364,
            "range": "± 1134",
            "unit": "ns/iter"
          },
          {
            "name": "run_component/hello_warm_cache",
            "value": 1245593,
            "range": "± 16784",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/sequential/1",
            "value": 5205310,
            "range": "± 288592",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/parallel/1",
            "value": 5151520,
            "range": "± 873563",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/sequential/3",
            "value": 12191404,
            "range": "± 606594",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/parallel/3",
            "value": 9600907,
            "range": "± 325794",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/sequential/5",
            "value": 19256892,
            "range": "± 1346857",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/parallel/5",
            "value": 14776102,
            "range": "± 1155369",
            "unit": "ns/iter"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "yukihanastudy@gmail.com",
            "name": "flipslidersand",
            "username": "flipslidersand"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "2edfdb834a14c128cf87aee8cc8686a6d134de0e",
          "message": "docs: 事前ビルド済みパッケージの Quick start を追加する (#1) (#5)\n\nRelease 公開後の利用手順(検証・展開・デモ2本)と動作要件を追記。\nRelease が無い間はソースビルドと明記。要件は CI artifact を取得して実測した値\n(glibc 2.39 以上、libssl.so.3)。\n\nCo-authored-by: flipslidersand <205122478+flipslidersand@users.noreply.github.com>\nCo-authored-by: Claude Sonnet 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-10-31T20:16:13+09:00",
          "tree_id": "89d0912aa8e86d239221bd294a4a606fdd8575a7",
          "url": "https://github.com/flipslidersand-labs/fluxion/commit/2edfdb834a14c128cf87aee8cc8686a6d134de0e"
        },
        "date": 1793445631953,
        "tool": "cargo",
        "benches": [
          {
            "name": "cache/load_hit",
            "value": 1925685,
            "range": "± 14827",
            "unit": "ns/iter"
          },
          {
            "name": "cache/store_cold",
            "value": 53668450,
            "range": "± 2387470",
            "unit": "ns/iter"
          },
          {
            "name": "dag_build/50",
            "value": 33119,
            "range": "± 540",
            "unit": "ns/iter"
          },
          {
            "name": "dag_build/200",
            "value": 134488,
            "range": "± 1137",
            "unit": "ns/iter"
          },
          {
            "name": "run_component/hello_warm_cache",
            "value": 2048249,
            "range": "± 10361",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/sequential/1",
            "value": 9421368,
            "range": "± 188262",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/parallel/1",
            "value": 9042795,
            "range": "± 221482",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/sequential/3",
            "value": 20544544,
            "range": "± 446347",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/parallel/3",
            "value": 16323035,
            "range": "± 287505",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/sequential/5",
            "value": 32552793,
            "range": "± 670772",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/parallel/5",
            "value": 25632455,
            "range": "± 1529504",
            "unit": "ns/iter"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "yukihanastudy@gmail.com",
            "name": "flipslidersand",
            "username": "flipslidersand"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "82d309ee237fa8412e26aceeedc433108e240207",
          "message": "ci: no-ai-artifacts を追加する(AI 作業副産物の追跡を検出) (#6)\n\n.claude/ 配下と .mcp.json の追跡を CI で検出する。共通ジョブは qa-workflows\n(SHA 固定)。public リポへの混入事故の再発防止。\n\nCo-authored-by: flipslidersand <205122478+flipslidersand@users.noreply.github.com>\nCo-authored-by: Claude Sonnet 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-10-31T20:23:53+09:00",
          "tree_id": "033016855afabe9f6b7b060356c56c009c124ec3",
          "url": "https://github.com/flipslidersand-labs/fluxion/commit/82d309ee237fa8412e26aceeedc433108e240207"
        },
        "date": 1793446069911,
        "tool": "cargo",
        "benches": [
          {
            "name": "cache/load_hit",
            "value": 1308371,
            "range": "± 16254",
            "unit": "ns/iter"
          },
          {
            "name": "cache/store_cold",
            "value": 31888828,
            "range": "± 1872336",
            "unit": "ns/iter"
          },
          {
            "name": "dag_build/50",
            "value": 21397,
            "range": "± 1157",
            "unit": "ns/iter"
          },
          {
            "name": "dag_build/200",
            "value": 85597,
            "range": "± 7874",
            "unit": "ns/iter"
          },
          {
            "name": "run_component/hello_warm_cache",
            "value": 1311565,
            "range": "± 29849",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/sequential/1",
            "value": 5673758,
            "range": "± 231403",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/parallel/1",
            "value": 5397472,
            "range": "± 268682",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/sequential/3",
            "value": 13431607,
            "range": "± 394191",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/parallel/3",
            "value": 10892742,
            "range": "± 687514",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/sequential/5",
            "value": 21710413,
            "range": "± 1355464",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/parallel/5",
            "value": 16291718,
            "range": "± 679168",
            "unit": "ns/iter"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "yukihanastudy@gmail.com",
            "name": "flipslidersand",
            "username": "flipslidersand"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "5ebd0820821cb53df0ce90bca20a624fb941aae4",
          "message": "ci(release): ubuntu-22.04 でビルドし、要求 glibc の上限を検査する (#1) (#7)\n\nubuntu-latest(24.04)でビルドしたバイナリは glibc 2.39 以上を要求した。\n22.04 でビルドして対応 OS を広げ、GLIBC_MAX(2.35)を超える要求は失敗にする。\n\nCo-authored-by: flipslidersand <205122478+flipslidersand@users.noreply.github.com>\nCo-authored-by: Claude Sonnet 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-11-01T17:01:54+09:00",
          "tree_id": "bcccc93b45dbe6f84fd4bacf2a1bf16cd81d79e3",
          "url": "https://github.com/flipslidersand-labs/fluxion/commit/5ebd0820821cb53df0ce90bca20a624fb941aae4"
        },
        "date": 1793520351162,
        "tool": "cargo",
        "benches": [
          {
            "name": "cache/load_hit",
            "value": 1549228,
            "range": "± 18786",
            "unit": "ns/iter"
          },
          {
            "name": "cache/store_cold",
            "value": 41553425,
            "range": "± 6233646",
            "unit": "ns/iter"
          },
          {
            "name": "dag_build/50",
            "value": 25249,
            "range": "± 56",
            "unit": "ns/iter"
          },
          {
            "name": "dag_build/200",
            "value": 100845,
            "range": "± 3184",
            "unit": "ns/iter"
          },
          {
            "name": "run_component/hello_warm_cache",
            "value": 1585981,
            "range": "± 6639",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/sequential/1",
            "value": 10076785,
            "range": "± 3132664",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/parallel/1",
            "value": 10954392,
            "range": "± 2567224",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/sequential/3",
            "value": 18431309,
            "range": "± 5228982",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/parallel/3",
            "value": 10858519,
            "range": "± 2609899",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/sequential/5",
            "value": 25082358,
            "range": "± 5950275",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/parallel/5",
            "value": 28423444,
            "range": "± 4418190",
            "unit": "ns/iter"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "yukihanastudy@gmail.com",
            "name": "flipslidersand",
            "username": "flipslidersand"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "f1b399dcf9eb45cf68ad0fcb52ec46aae5520e97",
          "message": "ci(release): キャッシュを OS イメージごとに分け、cargo-component は実行できるかで判定する (#8)\n\nubuntu-22.04 の試走(run 41287183581)が、24.04 の試走でキャッシュされた cargo-component\n(GLIBC_2.39 を要求)の復元で失敗した。glibc 要件を下げるための 22.04 化が、キャッシュ経由で\n24.04 の成果物を持ち込むと打ち消される。キャッシュ鍵に OS イメージを含め、cargo-component は\n--version を実行して判定し、動かなければ再インストールする。\n\nCo-authored-by: flipslidersand <205122478+flipslidersand@users.noreply.github.com>\nCo-authored-by: Claude Sonnet 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-11-01T17:13:17+09:00",
          "tree_id": "523abf7f4b05d3e3fd8543a5a84e25dc72bdcfc5",
          "url": "https://github.com/flipslidersand-labs/fluxion/commit/f1b399dcf9eb45cf68ad0fcb52ec46aae5520e97"
        },
        "date": 1793521049907,
        "tool": "cargo",
        "benches": [
          {
            "name": "cache/load_hit",
            "value": 1794447,
            "range": "± 9037",
            "unit": "ns/iter"
          },
          {
            "name": "cache/store_cold",
            "value": 54857830,
            "range": "± 1226308",
            "unit": "ns/iter"
          },
          {
            "name": "dag_build/50",
            "value": 31060,
            "range": "± 144",
            "unit": "ns/iter"
          },
          {
            "name": "dag_build/200",
            "value": 122886,
            "range": "± 8994",
            "unit": "ns/iter"
          },
          {
            "name": "run_component/hello_warm_cache",
            "value": 1845766,
            "range": "± 10950",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/sequential/1",
            "value": 6247440,
            "range": "± 90577",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/parallel/1",
            "value": 6208271,
            "range": "± 99975",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/sequential/3",
            "value": 15282101,
            "range": "± 249922",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/parallel/3",
            "value": 11538197,
            "range": "± 286266",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/sequential/5",
            "value": 24801678,
            "range": "± 499263",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/parallel/5",
            "value": 17386650,
            "range": "± 465886",
            "unit": "ns/iter"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "yukihanastudy@gmail.com",
            "name": "flipslidersand",
            "username": "flipslidersand"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "1eecac45bb90a2226b3d8dcef59e1c328bc34d91",
          "message": "docs: README の要件を、実測した glibc に直す (#1) (#9)\n\n試走(run 41287937278、ubuntu-22.04 でビルド)の artifact を取得して独立に検証した。バイナリが\n要求する最大の glibc シンボルは GLIBC_2.34(以前の ubuntu-24.04 ビルドは 2.39)。CI が\nubuntu-22.04 でスモークテストを行うこと、他のディストリビューションは未検証であることを明記する。\n\nCo-authored-by: flipslidersand <205122478+flipslidersand@users.noreply.github.com>\nCo-authored-by: Claude Sonnet 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-11-01T17:46:06+09:00",
          "tree_id": "0495feca2621822d0d7647c2942d61b5013a2670",
          "url": "https://github.com/flipslidersand-labs/fluxion/commit/1eecac45bb90a2226b3d8dcef59e1c328bc34d91"
        },
        "date": 1793523004511,
        "tool": "cargo",
        "benches": [
          {
            "name": "cache/load_hit",
            "value": 1541455,
            "range": "± 7160",
            "unit": "ns/iter"
          },
          {
            "name": "cache/store_cold",
            "value": 41311648,
            "range": "± 5895642",
            "unit": "ns/iter"
          },
          {
            "name": "dag_build/50",
            "value": 25410,
            "range": "± 974",
            "unit": "ns/iter"
          },
          {
            "name": "dag_build/200",
            "value": 100094,
            "range": "± 414",
            "unit": "ns/iter"
          },
          {
            "name": "run_component/hello_warm_cache",
            "value": 1595534,
            "range": "± 6803",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/sequential/1",
            "value": 6619256,
            "range": "± 1235122",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/parallel/1",
            "value": 5460566,
            "range": "± 172714",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/sequential/3",
            "value": 13358740,
            "range": "± 2512162",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/parallel/3",
            "value": 12945483,
            "range": "± 4259706",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/sequential/5",
            "value": 21607453,
            "range": "± 2543590",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/parallel/5",
            "value": 15003116,
            "range": "± 330684",
            "unit": "ns/iter"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "205122478+flipslidersand@users.noreply.github.com",
            "name": "flipslidersand",
            "username": "flipslidersand"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "6f512ad4b8eb62c7ac05bd531cf8841761d8ea49",
          "message": "fix(ci): reusable workflow の固定 SHA を qa-workflows main 上の同内容コミットへ差し替える (#10)\n\n現在の固定先は qa-workflows の main から到達できず workflow が起動しない。\n変更は uses: 行の SHA だけで、呼び出す workflow の内容は同じ。\n\nCo-authored-by: Claude Sonnet 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-11-15T11:01:28+09:00",
          "tree_id": "e19decad4cd0357b1b7eddd1c090f1bfcd155932",
          "url": "https://github.com/flipslidersand-labs/fluxion/commit/6f512ad4b8eb62c7ac05bd531cf8841761d8ea49"
        },
        "date": 1794708943938,
        "tool": "cargo",
        "benches": [
          {
            "name": "cache/load_hit",
            "value": 1803864,
            "range": "± 7479",
            "unit": "ns/iter"
          },
          {
            "name": "cache/store_cold",
            "value": 58759807,
            "range": "± 4586705",
            "unit": "ns/iter"
          },
          {
            "name": "dag_build/50",
            "value": 28780,
            "range": "± 659",
            "unit": "ns/iter"
          },
          {
            "name": "dag_build/200",
            "value": 120653,
            "range": "± 556",
            "unit": "ns/iter"
          },
          {
            "name": "run_component/hello_warm_cache",
            "value": 1859244,
            "range": "± 8380",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/sequential/1",
            "value": 6979908,
            "range": "± 555112",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/parallel/1",
            "value": 6857096,
            "range": "± 354152",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/sequential/3",
            "value": 16305465,
            "range": "± 441259",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/parallel/3",
            "value": 12462686,
            "range": "± 324524",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/sequential/5",
            "value": 27169498,
            "range": "± 590744",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/parallel/5",
            "value": 19277400,
            "range": "± 463446",
            "unit": "ns/iter"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "205122478+flipslidersand@users.noreply.github.com",
            "name": "flipslidersand",
            "username": "flipslidersand"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "936b3ff98f74dad945272788312a15089c60f336",
          "message": "docs: private リポへの参照ブロックを削除する (#11)\n\nCo-authored-by: Claude Opus 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-11-22T09:55:09Z",
          "tree_id": "e06b8dd27055496fe69db74e074427e2f079a0f6",
          "url": "https://github.com/flipslidersand-labs/fluxion/commit/936b3ff98f74dad945272788312a15089c60f336"
        },
        "date": 1795342073080,
        "tool": "cargo",
        "benches": [
          {
            "name": "cache/load_hit",
            "value": 1572651,
            "range": "± 14996",
            "unit": "ns/iter"
          },
          {
            "name": "cache/store_cold",
            "value": 45064449,
            "range": "± 8492009",
            "unit": "ns/iter"
          },
          {
            "name": "dag_build/50",
            "value": 23924,
            "range": "± 187",
            "unit": "ns/iter"
          },
          {
            "name": "dag_build/200",
            "value": 99348,
            "range": "± 946",
            "unit": "ns/iter"
          },
          {
            "name": "run_component/hello_warm_cache",
            "value": 1621641,
            "range": "± 6072",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/sequential/1",
            "value": 5460806,
            "range": "± 231150",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/parallel/1",
            "value": 6286664,
            "range": "± 853688",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/sequential/3",
            "value": 18287419,
            "range": "± 7430895",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/parallel/3",
            "value": 10313858,
            "range": "± 860454",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/sequential/5",
            "value": 25339346,
            "range": "± 16972342",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/parallel/5",
            "value": 15821572,
            "range": "± 7549174",
            "unit": "ns/iter"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "205122478+flipslidersand@users.noreply.github.com",
            "name": "flipslidersand",
            "username": "flipslidersand"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "0d5d98d3088b14d30e459c556f15cbbf19a7a8d8",
          "message": "Merge pull request #22 from flipslidersand-labs/staging\n\nchore(merge-queue): promote staging",
          "timestamp": "2026-11-23T05:58:45Z",
          "tree_id": "0ca5038e7f46cf9f9b22bd13b480928279250c4e",
          "url": "https://github.com/flipslidersand-labs/fluxion/commit/0d5d98d3088b14d30e459c556f15cbbf19a7a8d8"
        },
        "date": 1795413759334,
        "tool": "cargo",
        "benches": [
          {
            "name": "cache/load_hit",
            "value": 1629093,
            "range": "± 26039",
            "unit": "ns/iter"
          },
          {
            "name": "cache/store_cold",
            "value": 47363570,
            "range": "± 1273438",
            "unit": "ns/iter"
          },
          {
            "name": "dag_build/50",
            "value": 26144,
            "range": "± 302",
            "unit": "ns/iter"
          },
          {
            "name": "dag_build/200",
            "value": 111568,
            "range": "± 1032",
            "unit": "ns/iter"
          },
          {
            "name": "run_component/hello_warm_cache",
            "value": 1727857,
            "range": "± 9236",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/sequential/1",
            "value": 6716344,
            "range": "± 150134",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/parallel/1",
            "value": 6740989,
            "range": "± 107892",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/sequential/3",
            "value": 17256388,
            "range": "± 1800276",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/parallel/3",
            "value": 13171713,
            "range": "± 683632",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/sequential/5",
            "value": 26995230,
            "range": "± 885888",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/parallel/5",
            "value": 19938396,
            "range": "± 457242",
            "unit": "ns/iter"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "205122478+flipslidersand@users.noreply.github.com",
            "name": "flipslidersand",
            "username": "flipslidersand"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "011ac5cfacf86ccb361b5f027ad80e2bc5ac1626",
          "message": "docs: CHANGELOG.md を作る (#17)\n\nKeep a Changelog 形式。未リリースなので [Unreleased] のみで、main のコミット\n(#2〜#10)から起こした。README の Status に更新方法を 1 行足す。\n\nCloses #16\n\nCo-authored-by: Claude Opus 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-11-23T06:44:29Z",
          "tree_id": "787b0bb933bc8f09a3011c2d020c1b1cc48b0274",
          "url": "https://github.com/flipslidersand-labs/fluxion/commit/011ac5cfacf86ccb361b5f027ad80e2bc5ac1626"
        },
        "date": 1795416516712,
        "tool": "cargo",
        "benches": [
          {
            "name": "cache/load_hit",
            "value": 1517107,
            "range": "± 25949",
            "unit": "ns/iter"
          },
          {
            "name": "cache/store_cold",
            "value": 40323744,
            "range": "± 1160834",
            "unit": "ns/iter"
          },
          {
            "name": "dag_build/50",
            "value": 23099,
            "range": "± 231",
            "unit": "ns/iter"
          },
          {
            "name": "dag_build/200",
            "value": 98180,
            "range": "± 346",
            "unit": "ns/iter"
          },
          {
            "name": "run_component/hello_warm_cache",
            "value": 1599721,
            "range": "± 2712",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/sequential/1",
            "value": 3431951,
            "range": "± 59146",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/parallel/1",
            "value": 3339511,
            "range": "± 70261",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/sequential/3",
            "value": 8713430,
            "range": "± 67120",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/parallel/3",
            "value": 5687808,
            "range": "± 24884",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/sequential/5",
            "value": 13984288,
            "range": "± 71252",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/parallel/5",
            "value": 8303526,
            "range": "± 83770",
            "unit": "ns/iter"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "205122478+flipslidersand@users.noreply.github.com",
            "name": "flipslidersand",
            "username": "flipslidersand"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "267f0eeb97e9fb0c8701b91b362468804b8ed482",
          "message": "Merge pull request #23 from flipslidersand-labs/staging\n\nchore(merge-queue): promote staging",
          "timestamp": "2026-11-23T07:08:49Z",
          "tree_id": "787b0bb933bc8f09a3011c2d020c1b1cc48b0274",
          "url": "https://github.com/flipslidersand-labs/fluxion/commit/267f0eeb97e9fb0c8701b91b362468804b8ed482"
        },
        "date": 1795417970021,
        "tool": "cargo",
        "benches": [
          {
            "name": "cache/load_hit",
            "value": 1802468,
            "range": "± 7480",
            "unit": "ns/iter"
          },
          {
            "name": "cache/store_cold",
            "value": 57460431,
            "range": "± 1678463",
            "unit": "ns/iter"
          },
          {
            "name": "dag_build/50",
            "value": 28902,
            "range": "± 454",
            "unit": "ns/iter"
          },
          {
            "name": "dag_build/200",
            "value": 120712,
            "range": "± 1411",
            "unit": "ns/iter"
          },
          {
            "name": "run_component/hello_warm_cache",
            "value": 1863379,
            "range": "± 6966",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/sequential/1",
            "value": 5961322,
            "range": "± 72677",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/parallel/1",
            "value": 5869781,
            "range": "± 67352",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/sequential/3",
            "value": 14532085,
            "range": "± 174385",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/parallel/3",
            "value": 10837410,
            "range": "± 111044",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/sequential/5",
            "value": 24056322,
            "range": "± 344501",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/parallel/5",
            "value": 17162085,
            "range": "± 680273",
            "unit": "ns/iter"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "205122478+flipslidersand@users.noreply.github.com",
            "name": "flipslidersand",
            "username": "flipslidersand"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "e9e999aae1ada44037bf1c0c21dc1355336859a0",
          "message": "fix(deps): cargo-deny の advisories を解消する(wasmtime・url・rusqlite、chrono は期限つき ignore) (#14)\n\n* fix(deps): cargo-deny の advisories を解消する\n\n- wasmtime / wasmtime-wasi 48.0.8 -> 48.0.10、url 2.5.8 -> 2.5.9(lock のみ)\n- rusqlite 0.31 -> 0.41(libsqlite3-sys 0.28 -> 0.39.1、RUSTSEC-2026-0459)。\n  u64 の ToSql/FromSql は 0.31 と同じ実装が fallible_uint feature に移ったので有効にする\n- chrono(RUSTSEC-2026-0543、unmaintained・安全な更新なし)は cron と\n  opentelemetry-stdout 経由でも入るため、理由と見直し期限つきで ignore\n\nCloses #13\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\n\n* docs(changelog): cargo-deny の解消を [Unreleased] の Security に記す (#13)\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\n\n---------\n\nCo-authored-by: Claude Opus 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-11-23T07:21:25Z",
          "tree_id": "ab603dbee5ce81439cdd23a661a5ce9b8d4a09ca",
          "url": "https://github.com/flipslidersand-labs/fluxion/commit/e9e999aae1ada44037bf1c0c21dc1355336859a0"
        },
        "date": 1795418885458,
        "tool": "cargo",
        "benches": [
          {
            "name": "cache/load_hit",
            "value": 1820370,
            "range": "± 14026",
            "unit": "ns/iter"
          },
          {
            "name": "cache/store_cold",
            "value": 56467034,
            "range": "± 1548789",
            "unit": "ns/iter"
          },
          {
            "name": "dag_build/50",
            "value": 29168,
            "range": "± 1232",
            "unit": "ns/iter"
          },
          {
            "name": "dag_build/200",
            "value": 120104,
            "range": "± 699",
            "unit": "ns/iter"
          },
          {
            "name": "run_component/hello_warm_cache",
            "value": 1847075,
            "range": "± 15545",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/sequential/1",
            "value": 6624243,
            "range": "± 187706",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/parallel/1",
            "value": 6095707,
            "range": "± 152952",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/sequential/3",
            "value": 15013620,
            "range": "± 186856",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/parallel/3",
            "value": 11151410,
            "range": "± 153972",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/sequential/5",
            "value": 23898345,
            "range": "± 382888",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/parallel/5",
            "value": 17174416,
            "range": "± 268329",
            "unit": "ns/iter"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "205122478+flipslidersand@users.noreply.github.com",
            "name": "flipslidersand",
            "username": "flipslidersand"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "850670dd015b9d7edf3bbc7d90214bb1c2e508c7",
          "message": "docs: リポの分析と週ごとの数字を置く (#24)\n\nCo-authored-by: Claude Opus 5.6 <noreply@anthropic.com>",
          "timestamp": "2026-12-27T18:09:55+09:00",
          "tree_id": "23c1d6460dd74c687f58ce8166928ae5725c38f1",
          "url": "https://github.com/flipslidersand-labs/fluxion/commit/850670dd015b9d7edf3bbc7d90214bb1c2e508c7"
        },
        "date": 1798363418099,
        "tool": "cargo",
        "benches": [
          {
            "name": "cache/load_hit",
            "value": 2121383,
            "range": "± 24826",
            "unit": "ns/iter"
          },
          {
            "name": "cache/store_cold",
            "value": 57077299,
            "range": "± 1147686",
            "unit": "ns/iter"
          },
          {
            "name": "dag_build/50",
            "value": 30593,
            "range": "± 179",
            "unit": "ns/iter"
          },
          {
            "name": "dag_build/200",
            "value": 129489,
            "range": "± 546",
            "unit": "ns/iter"
          },
          {
            "name": "run_component/hello_warm_cache",
            "value": 2203408,
            "range": "± 15629",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/sequential/1",
            "value": 5735963,
            "range": "± 115871",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/parallel/1",
            "value": 5529370,
            "range": "± 63175",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/sequential/3",
            "value": 14266450,
            "range": "± 128182",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/parallel/3",
            "value": 9263631,
            "range": "± 108504",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/sequential/5",
            "value": 22856124,
            "range": "± 295184",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/parallel/5",
            "value": 14417953,
            "range": "± 235988",
            "unit": "ns/iter"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "205122478+flipslidersand@users.noreply.github.com",
            "name": "flipslidersand",
            "username": "flipslidersand"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "85fba9f949c5b22082c6d8184f25657ea460e7ec",
          "message": "ci: qa-workflows の reusable を @main で参照する (#26)\n\n* ci: qa-workflows の reusable を @main で参照する\n\nSHA 固定をやめ、reusable の修正が届くようにする。秘密の検出の中身は betterleaks になる(qa-workflows#334)。\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\n\n* ci(e2e): componentize-py を 0.25.1 に固定する\n\n版を指定していなかったため 0.26.0 が入り、e2e の python_hello_build が\n\"no implementation registered for fluxion:task/processor@0.1.0\" で落ちた。\n11 月に通った run は 0.25.1 だった。\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\n\n---------\n\nCo-authored-by: Claude Opus 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-12-31T14:55:42+09:00",
          "tree_id": "fe4bbc37ed2df57b1241249e32c0c5696958327d",
          "url": "https://github.com/flipslidersand-labs/fluxion/commit/85fba9f949c5b22082c6d8184f25657ea460e7ec"
        },
        "date": 1798696794385,
        "tool": "cargo",
        "benches": [
          {
            "name": "cache/load_hit",
            "value": 1586247,
            "range": "± 11708",
            "unit": "ns/iter"
          },
          {
            "name": "cache/store_cold",
            "value": 45683929,
            "range": "± 9267362",
            "unit": "ns/iter"
          },
          {
            "name": "dag_build/50",
            "value": 23462,
            "range": "± 106",
            "unit": "ns/iter"
          },
          {
            "name": "dag_build/200",
            "value": 97923,
            "range": "± 1319",
            "unit": "ns/iter"
          },
          {
            "name": "run_component/hello_warm_cache",
            "value": 1687442,
            "range": "± 19163",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/sequential/1",
            "value": 9085856,
            "range": "± 2201776",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/parallel/1",
            "value": 12931357,
            "range": "± 3956083",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/sequential/3",
            "value": 31651174,
            "range": "± 8347787",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/parallel/3",
            "value": 27281399,
            "range": "± 8559692",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/sequential/5",
            "value": 39952707,
            "range": "± 14002666",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/parallel/5",
            "value": 22533093,
            "range": "± 5450340",
            "unit": "ns/iter"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "205122478+flipslidersand@users.noreply.github.com",
            "name": "flipslidersand",
            "username": "flipslidersand"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "1cce42b76539540d26897938dbc391ae96b03f84",
          "message": "fix(deps): wasmtime 48.0.12 と serde_json 1.0.158 に上げて cargo-deny を直す (#27)\n\n* fix(deps): wasmtime 48.0.12 と serde_json 1.0.158 に上げて cargo-deny の advisories を解消する\n\nCo-Authored-By: Claude Sonnet 5.6 <noreply@anthropic.com>\n\n* fix(deps): yank された pin-project-lite 0.2.17 を差し替える\n\nCo-Authored-By: Claude Sonnet 5.6 <noreply@anthropic.com>\n\n---------\n\nCo-authored-by: Claude Sonnet 5.6 <noreply@anthropic.com>",
          "timestamp": "2026-12-31T16:21:57+09:00",
          "tree_id": "6d8caaa4fca3fa91d4638aa87fb1e88cf0906927",
          "url": "https://github.com/flipslidersand-labs/fluxion/commit/1cce42b76539540d26897938dbc391ae96b03f84"
        },
        "date": 1798702094657,
        "tool": "cargo",
        "benches": [
          {
            "name": "cache/load_hit",
            "value": 1537832,
            "range": "± 3810",
            "unit": "ns/iter"
          },
          {
            "name": "cache/store_cold",
            "value": 40741093,
            "range": "± 714130",
            "unit": "ns/iter"
          },
          {
            "name": "dag_build/50",
            "value": 23143,
            "range": "± 263",
            "unit": "ns/iter"
          },
          {
            "name": "dag_build/200",
            "value": 98472,
            "range": "± 431",
            "unit": "ns/iter"
          },
          {
            "name": "run_component/hello_warm_cache",
            "value": 1635028,
            "range": "± 3844",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/sequential/1",
            "value": 3447107,
            "range": "± 47135",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/parallel/1",
            "value": 3410284,
            "range": "± 45823",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/sequential/3",
            "value": 9139433,
            "range": "± 322447",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/parallel/3",
            "value": 5714778,
            "range": "± 11582",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/sequential/5",
            "value": 14307005,
            "range": "± 39740",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/parallel/5",
            "value": 8630055,
            "range": "± 80139",
            "unit": "ns/iter"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "205122478+flipslidersand@users.noreply.github.com",
            "name": "flipslidersand",
            "username": "flipslidersand"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "5b9c14720bd6dd79999909572e241deffe49ca19",
          "message": "ci: runs-on を変更の出どころで振り分ける(外部 fork の PR だけ GitHub-hosted) (#25)\n\nCo-authored-by: Claude Opus 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-12-31T16:28:33+09:00",
          "tree_id": "c5cbcb3b96748c79ba30bda4e9d10cd468718ad6",
          "url": "https://github.com/flipslidersand-labs/fluxion/commit/5b9c14720bd6dd79999909572e241deffe49ca19"
        },
        "date": 1798702379091,
        "tool": "cargo",
        "benches": [
          {
            "name": "cache/load_hit",
            "value": 1534081,
            "range": "± 11782",
            "unit": "ns/iter"
          },
          {
            "name": "cache/store_cold",
            "value": 41326719,
            "range": "± 678007",
            "unit": "ns/iter"
          },
          {
            "name": "dag_build/50",
            "value": 23184,
            "range": "± 176",
            "unit": "ns/iter"
          },
          {
            "name": "dag_build/200",
            "value": 98513,
            "range": "± 565",
            "unit": "ns/iter"
          },
          {
            "name": "run_component/hello_warm_cache",
            "value": 1631688,
            "range": "± 4883",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/sequential/1",
            "value": 3595794,
            "range": "± 51765",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/parallel/1",
            "value": 3524648,
            "range": "± 84907",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/sequential/3",
            "value": 8962969,
            "range": "± 67221",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/parallel/3",
            "value": 5860870,
            "range": "± 62898",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/sequential/5",
            "value": 15153590,
            "range": "± 134516",
            "unit": "ns/iter"
          },
          {
            "name": "workflow_run/parallel/5",
            "value": 9070907,
            "range": "± 216361",
            "unit": "ns/iter"
          }
        ]
      }
    ]
  }
}