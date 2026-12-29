;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.memo.choice
  "Replay decisions shared by the memo and rewrites outside root planning.")

(def ^:dynamic *select-plan*
  "Test hook receiving a decision key, winner and executable alternatives.
  Return one of the offered choices. For a prefer decision with a nil rival,
  the selector may return nil to decline the rewrite. Replay selects the
  :conventional choice whose ::value is nil. For a memo decision, the
  selector must always return a non-nil plan.
  Callers must isolate the plan cache."
  nil)

(def ^:dynamic *join-search*
  "Offline replay only, with *select-plan* and an isolated plan cache.
  :final-offers includes priced extensions before the final prefix merge.
  :all-orders preserves ordered prefixes in small components."
  nil)

(defn prefer
  "Offer a proven rewrite and its original implementation for replay.
  Only the selected implementation runs. A nil rival declines the rewrite."
  [key winner rival]
  (if *select-plan*
    ;; Keep the role separate from the payload. Even nil can be a valid
    ;; conventional choice, and a shape may have its own :kind.
    (::value (*select-plan* key {:kind :rewrite ::value winner}
                            [{:kind :conventional ::value rival}]))
    winner))
