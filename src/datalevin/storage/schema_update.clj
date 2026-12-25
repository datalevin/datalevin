;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.storage.schema-update
  "Validate schema edits and migrate values between storage types."
  (:require
   [datalevin.bits :as b]
   [datalevin.constants :as c]
   [datalevin.custom-datalog :as cd]
   [datalevin.datom :as d]
   [datalevin.index :as idx :refer [encode-giant-datom]]
   [datalevin.interface :as i :refer [transact-kv list-range max-gt schema]]
   [datalevin.lmdb :as lmdb]
   [datalevin.prepare :as prep]
   [datalevin.storage.access :refer [store-lmdb]]
   [datalevin.storage.schema
    :refer [normalize-schema-renames populated-attr? prepare-schema-update
            resolve-renamed-schema-patches schema-rename-plans update-schema
            validate-schema-operations]]
   [datalevin.util :refer [raise]]
   [datalevin.validate :as vld])
  (:import
   [org.eclipse.collections.impl.list.mutable FastList]
   [datalevin.datom Datom]
   [datalevin.bits Retrieved Indexable]))

(defn check [store attr old new]
  (vld/validate-schema-mutation store (store-lmdb store) attr old new))

(defn- plan-schema-update
  [store schema-update del-attrs rename-map]
  (validate-schema-operations schema-update del-attrs rename-map)
  (let [schema-update (or schema-update {})
        deletions     (vec (set (or del-attrs [])))
        deletion-set  (set deletions)
        renames       (normalize-schema-renames (or rename-map {}))
        endpoints     (concat (keys renames) (vals renames))]
    (when-let [attr (first (filter deletion-set (keys schema-update)))]
      (raise "Cannot patch and delete the same schema attribute"
               {:error     :schema/update-conflict
                :attribute attr}))
    (when-let [attr (first (filter deletion-set endpoints))]
      (raise "Cannot delete an attribute participating in a rename"
               {:error     :schema/update-conflict
                :attribute attr}))
    (let [current-schema  (schema store)
          rename-plans    (schema-rename-plans
                            current-schema schema-update renames)
          resolved-update (resolve-renamed-schema-patches
                            schema-update rename-plans)
          prepared-update (prepare-schema-update
                            current-schema resolved-update)]
      ;; Check every property mutation before any value re-encoding begins.
      (when (seq prepared-update)
        (vld/validate-schema (merge current-schema prepared-update)))
      (doseq [[attr new] prepared-update
              :let       [old (current-schema attr)]
              :when      old]
        (check store attr old new))
      (let [patched-schema
            (if (seq prepared-update)
              (merge current-schema
                     (update-schema current-schema prepared-update))
              current-schema)
            deletions-to-apply
            (filterv #(contains? patched-schema %) deletions)]
        (doseq [attr deletions-to-apply]
          (vld/validate-attr-deletable (populated-attr? store attr)))
        (let [after-deletions (apply dissoc patched-schema deletions)
              final-schema
              (reduce
                (fn [result {:keys [old new pending?]}]
                  (if pending?
                    (let [props (result old)]
                      (when (or (nil? props) (contains? result new))
                        (raise "Schema rename cannot be applied"
                                 {:error     :schema/rename-conflict
                                  :attribute old
                                  :target    new}))
                      (-> result (dissoc old) (assoc new props)))
                    result))
                after-deletions rename-plans)
              renames-to-apply
              (into {} (keep (fn [{:keys [old new pending?]}]
                               (when pending? [old new])))
                    rename-plans)]
          (vld/validate-schema final-schema)
          (cd/validate-schema! (store-lmdb store) final-schema)
          {:schema-update resolved-update
           :del-attrs     deletions-to-apply
           :rename-map    renames-to-apply
           :final-schema  final-schema})))))

(defn apply-schema-update!
  [store schema-update del-attrs rename-map]
  (let [{:keys [schema-update del-attrs rename-map final-schema]}
        (plan-schema-update store schema-update del-attrs rename-map)]
    (i/set-schema store schema-update)
    (doseq [attr del-attrs]
      (i/del-attr store attr))
    (doseq [[old new] rename-map]
      (i/rename-attr store old new))
    (let [result (schema store)]
      (when-not (= final-schema result)
        (raise "Schema update result differed from its validated plan"
                 {:error    :schema/update-conflict
                  :expected final-schema
                  :actual   result}))
      result)))

(defn migrate-attr-values!
  [store attr new-vt]
  (let [lmdb   (store-lmdb store)
        s      (schema store)
        props  (s attr)
        old-vt (idx/storage-type lmdb props)
        aid    (props :db/aid)
        noindex?
        (:db/noindex props)
        datoms (if noindex?
                 ;; Restrict duplicate values to this attribute before decoding.
                 ;; Unrelated custom payload references must not be resolved
                 ;; as a side effect of migrating this attribute.
                 (i/slice store :eav
                         (d/datom c/e0 attr c/v0)
                         (d/datom c/emax attr c/vmax))
                 (i/slice store :ave
                         (d/datom c/e0 attr c/v0)
                         (d/datom c/emax attr c/vmax)))]
    (when (seq datoms)
      (let [errors  (volatile! [])
            coerced (mapv
                      (fn [^Datom datom]
                        (try
                          (let [v     (.-v datom)
                                new-v (prep/type-coercion new-vt v)]
                            [datom new-v])
                          (catch Exception ex
                            (vswap! errors conj
                                    {:entity (.-e datom)
                                     :value  (.-v datom)
                                     :error  (.getMessage ex)})
                            nil)))
                      datoms)]
        (when (seq @errors)
          (raise "Cannot migrate attribute values to new type"
                   {:attribute   attr
                    :target-type new-vt
                    :errors      @errors}))
        (let [txs       (FastList.)
              threshold c/*giants-zstd-threshold*
              level     c/*giants-zstd-level*]
          ;; 1) delete old datoms using old :data encoding
          (doseq [[^Datom datom _] coerced]
            (let [e  (.-e datom)
                  v  (.-v datom)
                  i  ^Indexable (b/indexable e aid v old-vt c/g0)
                  gt (when (b/giant? i)
                       (let [[_ ^Retrieved r]
                             (nth
                               (list-range
                                 lmdb c/eav [:closed e e] :id
                                 [:closed
                                  i
                                  (Indexable. e aid v (.-f i) (.-b i) c/gmax)]
                                 :avg)
                               0)]
                         (.-g r)))
                  ii (Indexable. e aid v (.-f i) (.-b i) (or gt c/normal))]
              (when-not noindex?
                (.add txs (lmdb/kv-tx :del-list c/ave ii [e] :avg :id)))
              (.add txs (lmdb/kv-tx :del-list c/eav e [ii] :id :avg))
              (when gt
                (.add txs (lmdb/kv-tx :del c/giants gt :id)))))
          ;; 2) insert new datoms using new typed encoding
          (doseq [[^Datom datom new-v] coerced]
            (let [e      (.-e datom)
                  cur-gt (max-gt store)
                  i      (b/indexable e aid new-v new-vt cur-gt)
                  giant? (b/giant? i)]
              (when-not noindex?
                (.add txs (lmdb/kv-tx :put c/ave i e :avg :id)))
              (.add txs (lmdb/kv-tx :put c/eav e i :id :avg))
              (when giant?
                (i/advance-max-gt store)
                (let [{:keys [value vtype]} (encode-giant-datom
                                              (d/datom e attr new-v) nil
                                              threshold level)]
                  (.add txs (lmdb/kv-tx :put c/giants cur-gt value
                                        :id vtype [:append]))))))
          ;; 3) single atomic write
          (transact-kv lmdb txs))))))
