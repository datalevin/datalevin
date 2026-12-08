(ns datalevin.inline-test
  (:require [clojure.test :refer [deftest is]]
            [datalevin.inline :as inl]))

(defprotocol Capability
  (capability [value]))

(deftype DirectCapability []
  Capability
  (capability [_] :direct))

(defn- capable? [value]
  (inl/implements-protocol? Capability value))

(extend-protocol Capability
  CharSequence
  (capability [_] :extended)
  nil
  (capability [_] :nil))

(deftest interface-and-extension-capability-checks
  (is (true? (capable? (DirectCapability.))))
  (is (true? (capable? (StringBuilder.))))
  (is (true? (capable? nil)))
  (is (false? (capable? (Object.))))
  (let [calls (atom 0)]
    (is (false? (inl/implements-protocol? Capability (swap! calls inc))))
    (is (= 1 @calls))))
