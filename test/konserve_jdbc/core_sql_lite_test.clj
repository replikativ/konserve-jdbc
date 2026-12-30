(ns konserve-jdbc.core-sql-lite-test
  (:require [next.jdbc :as jdbc]
            [clojure.test :refer [deftest is testing use-fixtures]]
            [clojure.core.async :refer [<!!]]
            [clojure.string :as str]
            [konserve.core :as k]
            [konserve.compliance-test :refer [compliance-test]]
            [konserve-jdbc.core :refer [release]]
            [konserve.secret :as secret]
            [konserve.store :as store]
            [konserve-jdbc.util :refer [with-dir test-multi-operations-sync
                                        test-multi-operations-async
                                        test-conditional-writes
                                        test-concurrent-fenced-counter
                                        test-concurrent-create-if-absent
                                        test-duplicate-insert-is-classified
                                        test-comparison-is-byte-exact
                                        test-conditional-delete-keeps-a-newer-value
                                        test-enumeration-does-not-break-fenced-writes
                                        test-multi-read-cannot-poison-a-fenced-write
                                        test-only-a-fenced-write-deposits
                                        test-key-pages
                                        test-batch-delete
                                        test-gc-sweep-pages
                                        test-batch-delete-reports-survivors
                                        default-num-keys]])
  (:import [java.util UUID]))

(use-fixtures :once (partial with-dir "./tmp/sql"))

(def db-spec
  {:backend :jdbc
   :dbtype "sqlite"
   :dbname "./tmp/sql/konserve"
   :id (UUID/randomUUID)})

(deftest wrapped-passwords-use-distinct-pools-test
  (let [url "jdbc:sqlite:./tmp/sql/wrapped"
        password "sqlite-first-password"
        other-password "sqlite-second-password"
        opts {:sync? true}
        spec (-> db-spec
                 (dissoc :dbtype :dbname)
                 (assoc :jdbc-url (secret/secret url) :password (secret/secret password)))
        a (store/connect-store spec opts)]
    (try
      (let [b (store/connect-store (assoc spec :password (secret/secret other-password)) opts)]
        (try
          (let [c (store/connect-store (-> spec
                                           (dissoc :jdbc-url)
                                           (assoc :connection-uri url :password password))
                                       opts)]
            (try
              (is (not (identical? (get-in a [:backing :connection]) (get-in b [:backing :connection]))))
              (is (identical? (get-in a [:backing :connection]) (get-in c [:backing :connection])))
              (k/assoc a :shared {:value 42} opts)
              (is (= {:value 42} (k/get b :shared nil opts)))
              (is (secret/secret? (get-in a [:backing :db-spec :jdbc-url])))
              (is (not-any? #(str/includes? (pr-str [a b c]) %) [password other-password]))
              (finally (release c opts))))
          (finally (release b opts))))
      (finally
        (release a opts)
        (store/delete-store spec opts)))))

(deftest jdbc-compliance-sync-test
  (let [spec (assoc db-spec :table "compliance_test")
        _ (store/delete-store spec {:sync? true})
        store (store/connect-store spec {:sync? true})]
    (testing "Compliance test with synchronous store"
      (compliance-test store))
    (release store {:sync? true})
    (store/delete-store spec {:sync? true})))

(deftest jdbc-compliance-async-test
  (let [spec (assoc db-spec :table "compliance_test")
        _ (<!! (store/delete-store spec {:sync? false}))
        store (<!! (store/connect-store spec {:sync? false}))]
    (testing "Compliance test with asynchronous store"
      (compliance-test store))
    (<!! (release store {:sync? false}))
    (<!! (store/delete-store spec {:sync? false}))))

(deftest jdbc-multi-operations-sync-test
  (let [spec (assoc db-spec :table "multi_test")
        _ (store/delete-store spec {:sync? true})
        store (store/connect-store spec {:sync? true})]
    (testing "Multi-operations test with synchronous store"
      (test-multi-operations-sync store "SQLite" default-num-keys))
    (release store {:sync? true})
    (store/delete-store spec {:sync? true})))

(deftest jdbc-multi-operations-async-test
  (let [spec (assoc db-spec :table "multi_test")
        _ (<!! (store/delete-store spec {:sync? false}))
        store (<!! (store/connect-store spec {:sync? false}))]
    (testing "Multi-operations test with asynchronous store"
      (test-multi-operations-async store "SQLite" default-num-keys))
    (<!! (release store {:sync? false}))
    (<!! (store/delete-store spec {:sync? false}))))

(deftest jdbc-conditional-write-test
  (let [spec (assoc db-spec :table "conditional_test")
        _ (store/delete-store spec {:sync? true})]
    (testing "Conditional write contract on SQLite"
      (test-conditional-writes #(do (store/delete-store spec {:sync? true})
                                    (store/connect-store spec {:sync? true}))
                               #(release % {:sync? true})
                               :machine))
    (store/delete-store spec {:sync? true})))

(deftest jdbc-concurrent-fenced-counter-test
  (let [spec (assoc db-spec :table "fenced_counter_test")
        _ (store/delete-store spec {:sync? true})]
    (testing "Concurrent fenced increments on SQLite lose nothing"
      (test-concurrent-fenced-counter #(store/connect-store spec {:sync? true})
                                      #(release % {:sync? true})
                                      2 10))
    (store/delete-store spec {:sync? true})))

(deftest jdbc-fence-mechanism-test
  (let [spec (assoc db-spec :table "fence_mechanism_test")
        _ (store/delete-store spec {:sync? true})
        store (store/connect-store spec {:sync? true})]
    (testing "The database refuses a duplicate key in a way we can classify (SQLite)"
      (test-duplicate-insert-is-classified store))
    (testing "The fenced comparison is byte-exact (SQLite)"
      (test-comparison-is-byte-exact store))
    (release store {:sync? true})
    (store/delete-store spec {:sync? true})))

(deftest jdbc-concurrent-create-if-absent-test
  (let [spec (assoc db-spec :table "contested_create_test")
        _ (store/delete-store spec {:sync? true})]
    (testing "Contested create-if-absent on SQLite has exactly one winner"
      (test-concurrent-create-if-absent #(store/connect-store spec {:sync? true})
                                        #(release % {:sync? true})
                                        2))
    (store/delete-store spec {:sync? true})))

(deftest jdbc-conditional-delete-race-test
  (let [spec (assoc db-spec :table "contested_delete_test")
        _ (store/delete-store spec {:sync? true})]
    (testing "A conditional delete keeps a value written since it was read on SQLite"
      (test-conditional-delete-keeps-a-newer-value #(store/connect-store spec {:sync? true})
                                                   #(release % {:sync? true})))
    (store/delete-store spec {:sync? true})))

(deftest jdbc-enumeration-vs-fenced-write-test
  (let [spec (assoc db-spec :table "swept_counter_test")
        _ (store/delete-store spec {:sync? true})]
    (testing "A k/keys sweep does not manufacture conflicts on SQLite"
      (test-enumeration-does-not-break-fenced-writes #(store/connect-store spec {:sync? true})
                                                     #(release % {:sync? true})
                                                     150))
    (store/delete-store spec {:sync? true})))

(deftest jdbc-multi-read-poisoning-test
  (let [spec (assoc db-spec :table "poison_test")
        _ (store/delete-store spec {:sync? true})]
    (testing "A multi-read cannot redirect a fenced write on SQLite"
      (test-multi-read-cannot-poison-a-fenced-write #(store/connect-store spec {:sync? true})
                                                    #(release % {:sync? true})))
    (store/delete-store spec {:sync? true})))

(deftest jdbc-deposit-gate-test
  (let [spec (assoc db-spec :table "deposit_gate_test")
        _ (store/delete-store spec {:sync? true})]
    (testing "Only a conditional write's own read deposits metadata on SQLite"
      (test-only-a-fenced-write-deposits #(store/connect-store spec {:sync? true})
                                         #(release % {:sync? true})))
    (store/delete-store spec {:sync? true})))

(deftest jdbc-key-pages-test
  (let [spec (assoc db-spec :table "key_pages_test")
        _ (store/delete-store spec {:sync? true})
        store (store/connect-store spec {:sync? true})]
    (testing "Paged physical-key scan on SQLite"
      (test-key-pages store))
    (release store {:sync? true})
    (store/delete-store spec {:sync? true})))

(deftest jdbc-batch-delete-test
  (let [spec (assoc db-spec :table "batch_delete_test")
        _ (store/delete-store spec {:sync? true})
        store (store/connect-store spec {:sync? true})]
    (testing "Non-atomic batch deletion on SQLite"
      (test-batch-delete store))
    (release store {:sync? true})
    (store/delete-store spec {:sync? true})))

(deftest jdbc-gc-sweep-pages-test
  (let [spec (assoc db-spec :table "gc_sweep_test")
        _ (store/delete-store spec {:sync? true})
        store (store/connect-store spec {:sync? true})]
    (testing "konserve.gc/sweep! pages and batch-deletes on SQLite"
      (test-gc-sweep-pages store))
    (release store {:sync? true})
    (store/delete-store spec {:sync? true})))

(deftest jdbc-batch-delete-survivor-test
  (let [spec (assoc db-spec :table "batch_survivor_test")
        _ (store/delete-store spec {:sync? true})
        store (store/connect-store spec {:sync? true})]
    (testing "A row a trigger keeps is reported failed, not deleted (SQLite)"
      (test-batch-delete-reports-survivors
       store
       (fn [connection table store-key]
         ;; RAISE(IGNORE) skips the row and lets the statement succeed
         (jdbc/execute! connection [(str "CREATE TRIGGER keep_row BEFORE DELETE ON " table
                                         " WHEN OLD.id = '" store-key "'"
                                         " BEGIN SELECT RAISE(IGNORE); END")]))))
    (release store {:sync? true})
    (store/delete-store spec {:sync? true})))
