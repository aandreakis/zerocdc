import Lake
open Lake DSL

package zerocdc where
  leanOptions := #[
    ⟨`autoImplicit, false⟩
  ]

@[default_target]
lean_lib ZeroCDC where
  roots := #[`ZeroCDC]
