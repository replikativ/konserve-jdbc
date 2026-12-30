(ns konserve-jdbc.core-sqlserver-test
  (:require [clojure.test :refer [deftest is testing use-fixtures]]
            [clojure.core.async :refer [<!!]]
            [konserve.compliance-test :refer [compliance-test]]
            [konserve-jdbc.core :refer [release]]
            [konserve.store :as store]
            [konserve-jdbc.util :refer [test-multi-operations-sync test-multi-operations-async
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
                                        default-num-keys]])
  (:import [java.util UUID]))

(def db-spec
  ;; A URL rather than :dbname/:host/...: mssql-jdbc 10+ encrypts by default
  ;; and the CI server's certificate is self-signed, and a driver property
  ;; reaches the connection only through the URL (`next.jdbc.connection/->pool`
  ;; hands the other keys of a :dbtype spec to c3p0 as bean properties).
  {:backend :jdbc
   :dbtype "sqlserver"
   :jdbcUrl "sqlserver://sa:passwordA1!@localhost/tempdb?trustServerCertificate=true"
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

(deftest jdbc-multi-operations-sync-test
  (let [spec (assoc db-spec :table "multi_test")
        _ (store/delete-store spec {:sync? true})
        store (store/connect-store spec {:sync? true})]
    (testing "Multi-operations test with synchronous store"
      (test-multi-operations-sync store "SQL Server" default-num-keys))
    (release store {:sync? true})
    (store/delete-store spec {:sync? true})))

(deftest jdbc-multi-operations-async-test
  (let [spec (assoc db-spec :table "multi_test")
        _ (<!! (store/delete-store spec {:sync? false}))
        store (<!! (store/connect-store spec {:sync? false}))]
    (testing "Multi-operations test with asynchronous store"
      (test-multi-operations-async store "SQL Server" default-num-keys))
    (<!! (release store {:sync? false}))
    (<!! (store/delete-store spec {:sync? false}))))

;; The same server as `core-mssql-test`, reached under the other dbtype name.
;; Both spellings map to the same statements and the same domain, and this is
;; where that stays true.
(deftest jdbc-conditional-write-test
  (let [spec (assoc db-spec :table "conditional_test_ss")
        _ (store/delete-store spec {:sync? true})]
    (testing "Conditional write contract on SQL Server"
      (test-conditional-writes #(do (store/delete-store spec {:sync? true})
                                    (store/connect-store spec {:sync? true}))
                               #(release % {:sync? true})
                               :global))
    (store/delete-store spec {:sync? true})))

(deftest jdbc-fence-mechanism-test
  (let [spec (assoc db-spec :table "fence_mechanism_test_ss")
        _ (store/delete-store spec {:sync? true})
        store (store/connect-store spec {:sync? true})]
    (testing "The database refuses a duplicate key in a way we can classify (SQL Server)"
      (test-duplicate-insert-is-classified store))
    (testing "The fenced comparison is byte-exact (SQL Server)"
      (test-comparison-is-byte-exact store))
    (release store {:sync? true})
    (store/delete-store spec {:sync? true})))

(deftest jdbc-concurrent-fenced-counter-test
  (let [spec (assoc db-spec :table "fenced_counter_test_ss")
        _ (store/delete-store spec {:sync? true})]
    (testing "Concurrent fenced increments on SQL Server lose nothing"
      (test-concurrent-fenced-counter #(store/connect-store spec {:sync? true})
                                      #(release % {:sync? true})
                                      4 15))
    (store/delete-store spec {:sync? true})))

(deftest jdbc-concurrent-create-if-absent-test
  (let [spec (assoc db-spec :table "contested_create_test_ss")
        _ (store/delete-store spec {:sync? true})]
    (testing "Contested create-if-absent on SQL Server has exactly one winner"
      (test-concurrent-create-if-absent #(store/connect-store spec {:sync? true})
                                        #(release % {:sync? true})
                                        4))
    (store/delete-store spec {:sync? true})))

(deftest jdbc-conditional-delete-race-test
  (let [spec (assoc db-spec :table "contested_delete_test")
        _ (store/delete-store spec {:sync? true})]
    (testing "A conditional delete keeps a value written since it was read on SQL Server"
      (test-conditional-delete-keeps-a-newer-value #(store/connect-store spec {:sync? true})
                                                   #(release % {:sync? true})))
    (store/delete-store spec {:sync? true})))

(deftest jdbc-enumeration-vs-fenced-write-test
  (let [spec (assoc db-spec :table "swept_counter_test_ss")
        _ (store/delete-store spec {:sync? true})]
    (testing "A k/keys sweep does not manufacture conflicts on SQL Server"
      (test-enumeration-does-not-break-fenced-writes #(store/connect-store spec {:sync? true})
                                                     #(release % {:sync? true})
                                                     150))
    (store/delete-store spec {:sync? true})))

(deftest jdbc-multi-read-poisoning-test
  (let [spec (assoc db-spec :table "poison_test_ss")
        _ (store/delete-store spec {:sync? true})]
    (testing "A multi-read cannot redirect a fenced write on SQL Server"
      (test-multi-read-cannot-poison-a-fenced-write #(store/connect-store spec {:sync? true})
                                                    #(release % {:sync? true})))
    (store/delete-store spec {:sync? true})))

(deftest jdbc-deposit-gate-test
  (let [spec (assoc db-spec :table "deposit_gate_test_ss")
        _ (store/delete-store spec {:sync? true})]
    (testing "Only a conditional write's own read deposits metadata on SQL Server"
      (test-only-a-fenced-write-deposits #(store/connect-store spec {:sync? true})
                                         #(release % {:sync? true})))
    (store/delete-store spec {:sync? true})))

(deftest jdbc-key-pages-test
  (let [spec (assoc db-spec :table "key_pages_test")
        _ (store/delete-store spec {:sync? true})
        store (store/connect-store spec {:sync? true})]
    (testing "Paged physical-key scan on SQL Server"
      (test-key-pages store))
    (release store {:sync? true})
    (store/delete-store spec {:sync? true})))

(deftest jdbc-batch-delete-test
  (let [spec (assoc db-spec :table "batch_delete_test")
        _ (store/delete-store spec {:sync? true})
        store (store/connect-store spec {:sync? true})]
    (testing "Non-atomic batch deletion on SQL Server"
      (test-batch-delete store))
    (release store {:sync? true})
    (store/delete-store spec {:sync? true})))

(deftest jdbc-gc-sweep-pages-test
  (let [spec (assoc db-spec :table "gc_sweep_test")
        _ (store/delete-store spec {:sync? true})
        store (store/connect-store spec {:sync? true})]
    (testing "konserve.gc/sweep! pages and batch-deletes on SQL Server"
      (test-gc-sweep-pages store))
    (release store {:sync? true})
    (store/delete-store spec {:sync? true})))
