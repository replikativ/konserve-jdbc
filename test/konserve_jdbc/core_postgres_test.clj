(ns konserve-jdbc.core-postgres-test
  (:require [next.jdbc :as jdbc]
            [clojure.test :refer [deftest is testing use-fixtures]]
            [clojure.core.async :refer [<!!]]
            [konserve.compliance-test :refer [compliance-test]]
            [konserve.impl.storage-layout :as sl]
            [konserve-jdbc.core :as jc :refer [release]]
            [konserve.store :as store]
            [konserve-jdbc.util :refer [test-multi-operations-sync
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

(def db-spec
  {:backend :jdbc
   :dbtype "postgresql"
   :dbname "config-test"
   :host "localhost"
   :user "alice"
   :password "foo"
   :id (UUID/randomUUID)})

(def jdbc-url
  {:backend :jdbc
   :jdbcUrl "postgresql://alice:foo@localhost/config-test"
   :id (UUID/randomUUID)})

(def jdbc-url-2
  {:backend :jdbc
   :jdbcUrl "postgresql://alice:foo@localhost/config-test?sslmode=disable"
   :id (UUID/randomUUID)})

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

(deftest jdbc-url-test
  (let [spec (assoc jdbc-url :table "compliance_test")
        _ (store/delete-store spec {:sync? true})
        store (store/connect-store spec {:sync? true})]
    (testing "Compliance test with synchronous store"
      (compliance-test store))
    (release store {:sync? true})
    (store/delete-store spec {:sync? true})))

(deftest jdbc-url-test-with-options
  (let [spec (assoc jdbc-url-2 :table "compliance_test")
        _ (store/delete-store spec {:sync? true})
        store (store/connect-store spec {:sync? true})]
    (testing "Compliance test with synchronous store"
      (compliance-test store))
    (release store {:sync? true})
    (store/delete-store spec {:sync? true})))

(deftest jdbc-multi-operations-sync-test
  (let [spec (assoc db-spec :table "multi_test")
        _ (store/delete-store spec {:sync? true})
        store (store/connect-store spec {:sync? true})]
    (testing "Multi-operations test with synchronous store"
      (test-multi-operations-sync store "PostgreSQL" default-num-keys))
    (release store {:sync? true})
    (store/delete-store spec {:sync? true})))

(deftest jdbc-multi-operations-async-test
  (let [spec (assoc db-spec :table "multi_test")
        _ (<!! (store/delete-store spec {:sync? false}))
        store (<!! (store/connect-store spec {:sync? false}))]
    (testing "Multi-operations test with asynchronous store"
      (test-multi-operations-async store "PostgreSQL" default-num-keys))
    (<!! (release store {:sync? false}))
    (<!! (store/delete-store spec {:sync? false}))))
(deftest jdbc-read-miss-safe-marker-test
  (testing "JDBC backing implements PReadMissSafe (io-operation skips the -blob-exists? SELECT probe on reads)"
    (is (satisfies? sl/PReadMissSafe (jc/->JDBCTable nil nil nil nil)))))

(deftest jdbc-conditional-write-test
  (let [spec (assoc db-spec :table "conditional_test")
        _ (store/delete-store spec {:sync? true})]
    (testing "Conditional write contract on Postgres"
      (test-conditional-writes #(do (store/delete-store spec {:sync? true})
                                    (store/connect-store spec {:sync? true}))
                               #(release % {:sync? true})
                               :global))
    (store/delete-store spec {:sync? true})))

(deftest jdbc-concurrent-fenced-counter-test
  (let [spec (assoc db-spec :table "fenced_counter_test")
        _ (store/delete-store spec {:sync? true})]
    (testing "Concurrent fenced increments on Postgres lose nothing"
      (test-concurrent-fenced-counter #(store/connect-store spec {:sync? true})
                                      #(release % {:sync? true})
                                      4 15))
    (store/delete-store spec {:sync? true})))

(deftest jdbc-fence-mechanism-test
  (let [spec (assoc db-spec :table "fence_mechanism_test")
        _ (store/delete-store spec {:sync? true})
        store (store/connect-store spec {:sync? true})]
    (testing "The database refuses a duplicate key in a way we can classify (Postgres)"
      (test-duplicate-insert-is-classified store))
    (testing "The fenced comparison is byte-exact (Postgres)"
      (test-comparison-is-byte-exact store))
    (release store {:sync? true})
    (store/delete-store spec {:sync? true})))

(deftest jdbc-concurrent-create-if-absent-test
  (let [spec (assoc db-spec :table "contested_create_test")
        _ (store/delete-store spec {:sync? true})]
    (testing "Contested create-if-absent on Postgres has exactly one winner"
      (test-concurrent-create-if-absent #(store/connect-store spec {:sync? true})
                                        #(release % {:sync? true})
                                        4))
    (store/delete-store spec {:sync? true})))

(deftest jdbc-conditional-delete-race-test
  (let [spec (assoc db-spec :table "contested_delete_test")
        _ (store/delete-store spec {:sync? true})]
    (testing "A conditional delete keeps a value written since it was read on Postgres"
      (test-conditional-delete-keeps-a-newer-value #(store/connect-store spec {:sync? true})
                                                   #(release % {:sync? true})))
    (store/delete-store spec {:sync? true})))

(deftest jdbc-enumeration-vs-fenced-write-test
  (let [spec (assoc db-spec :table "swept_counter_test")
        _ (store/delete-store spec {:sync? true})]
    (testing "A k/keys sweep does not manufacture conflicts on Postgres"
      (test-enumeration-does-not-break-fenced-writes #(store/connect-store spec {:sync? true})
                                                     #(release % {:sync? true})
                                                     150))
    (store/delete-store spec {:sync? true})))

(deftest jdbc-multi-read-poisoning-test
  (let [spec (assoc db-spec :table "poison_test")
        _ (store/delete-store spec {:sync? true})]
    (testing "A multi-read cannot redirect a fenced write on Postgres"
      (test-multi-read-cannot-poison-a-fenced-write #(store/connect-store spec {:sync? true})
                                                    #(release % {:sync? true})))
    (store/delete-store spec {:sync? true})))

(deftest jdbc-deposit-gate-test
  (let [spec (assoc db-spec :table "deposit_gate_test")
        _ (store/delete-store spec {:sync? true})]
    (testing "Only a conditional write's own read deposits metadata on Postgres"
      (test-only-a-fenced-write-deposits #(store/connect-store spec {:sync? true})
                                         #(release % {:sync? true})))
    (store/delete-store spec {:sync? true})))

(deftest jdbc-key-pages-test
  (let [spec (assoc db-spec :table "key_pages_test")
        _ (store/delete-store spec {:sync? true})
        store (store/connect-store spec {:sync? true})]
    (testing "Paged physical-key scan on PostgreSQL"
      (test-key-pages store))
    (release store {:sync? true})
    (store/delete-store spec {:sync? true})))

(deftest jdbc-batch-delete-test
  (let [spec (assoc db-spec :table "batch_delete_test")
        _ (store/delete-store spec {:sync? true})
        store (store/connect-store spec {:sync? true})]
    (testing "Non-atomic batch deletion on PostgreSQL"
      (test-batch-delete store))
    (release store {:sync? true})
    (store/delete-store spec {:sync? true})))

(deftest jdbc-gc-sweep-pages-test
  (let [spec (assoc db-spec :table "gc_sweep_test")
        _ (store/delete-store spec {:sync? true})
        store (store/connect-store spec {:sync? true})]
    (testing "konserve.gc/sweep! pages and batch-deletes on PostgreSQL"
      (test-gc-sweep-pages store))
    (release store {:sync? true})
    (store/delete-store spec {:sync? true})))

(deftest jdbc-batch-delete-survivor-test
  (let [spec (assoc db-spec :table "batch_survivor_test")
        _ (store/delete-store spec {:sync? true})
        store (store/connect-store spec {:sync? true})]
    (testing "A row a trigger keeps is reported failed, not deleted (PostgreSQL)"
      (test-batch-delete-reports-survivors
       store
       (fn [connection table store-key]
         ;; a BEFORE trigger returning NULL skips the row; the DELETE succeeds
         (jdbc/execute! connection [(str "CREATE OR REPLACE FUNCTION konserve_keep_row() RETURNS trigger AS $$ "
                                         "BEGIN IF OLD.id = '" store-key "' THEN RETURN NULL; END IF; RETURN OLD; END; "
                                         "$$ LANGUAGE plpgsql")])
         (jdbc/execute! connection [(str "CREATE TRIGGER keep_row BEFORE DELETE ON " table
                                         " FOR EACH ROW EXECUTE FUNCTION konserve_keep_row()")]))))
    (jdbc/execute! (:connection (:backing store)) ["DROP FUNCTION IF EXISTS konserve_keep_row() CASCADE"])
    (release store {:sync? true})
    (store/delete-store spec {:sync? true})))
