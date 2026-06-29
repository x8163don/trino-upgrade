# Trino Upgrade Plan

## Event Server 記錄
```python
import csv
from datetime import datetime, timedelta
from elasticsearch import Elasticsearch, helpers
import pandas as pd

# ================= 配置設定 =================
ES_HOSTS = ["http://localhost:9200"]  # 請替換為你的 ES 連線位置
INDEX_NAME = "trino-events-*"        # 請替換為你的 Index Name 或 Pattern
OUTPUT_CSV = "trino_report_metrics_7days.csv"

# 欄位對應設定 (請根據你實作在 ES 的實際欄位名稱修改)
FIELD_TIMESTAMP = "@timestamp"
FIELD_REPORT_NAME = "reportName"
FIELD_CPU_TIME = "cpu_time"      # 或是你的實際欄位名，如 cpuTimeMs
FIELD_MEMORY = "memory"          # 或是你的實際欄位名，如 memoryBytes
# ============================================

def get_es_client():
    return Elasticsearch(ES_HOSTS)

def fetch_data_and_aggregate():
    es = get_es_client()
    
    # 計算 7 天前的時間基準 (ISO 8601 格式)
    seven_days_ago = (datetime.utcnow() - timedelta(days=7)).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    
    # 定義查詢語法
    query = {
        "query": {
            "bool": {
                "must": [
                    {"range": {FIELD_TIMESTAMP: {"gte": seven_days_ago}}}
                ]
            }
        },
        "_source": [FIELD_REPORT_NAME, FIELD_CPU_TIME, FIELD_MEMORY]
    }
    
    print(f"開始自 ES 撈取過去 7 天的 Trino 事件 ({seven_days_ago} 至今)...")
    
    raw_data = []
    count = 0
    
    # 使用 helpers.scan (封裝了 Scroll API，能安全撈取大數據量)
    try:
        scan_docs = helpers.scan(
            client=es,
            query=query,
            index=INDEX_NAME,
            scroll="5m",      # 游標快照保留 5 分鐘
            size=5000         # 每批次撈取 5000 筆
        )
        
        for doc in scan_docs:
            source = doc["_source"]
            # 確保必要欄位存在，避免因異常資料導致腳本中斷
            if FIELD_REPORT_NAME in source:
                raw_data.append({
                    "reportName": source.get(FIELD_REPORT_NAME),
                    "cpu_time": float(source.get(FIELD_CPU_TIME, 0)),
                    "memory": float(source.get(FIELD_MEMORY, 0))
                })
                
            count += 1
            if count % 100000 == 0:
                print(f"已下載 {count} 筆原始記錄...")
                
    except Exception as e:
        print(f"撈取資料時發生錯誤: {e}")
        return

    print(f"資料撈取完畢，總計 {len(raw_data)} 筆。開始進行聚合統計...")
    
    if not raw_data:
        print("未找到任何資料，終止轉出。")
        return

    # 利用 Pandas 進行數據聚合與分析
    df = pd.DataFrame(raw_data)
    
    # 依據 reportName 分組，計算：次數、平均、最大值
    summary_df = df.groupby("reportName").agg(
        call_count=("reportName", "count"),
        avg_cpu_time=("cpu_time", "mean"),
        max_cpu_time=("cpu_time", "max"),
        avg_memory=("memory", "mean"),
        max_memory=("memory", "max")
    ).reset_index()
    
    # 四捨五入保留兩位小數
    summary_df = summary_df.round(2)
    
    # 依照呼叫次數由高到低排序
    summary_df = summary_df.sort_values(by="call_count", ascending=False)
    
    # 匯出成 CSV
    summary_df.to_csv(OUTPUT_CSV, index=False, encoding="utf-8-sig")
    print(f"成功將統計結果匯出至: {OUTPUT_CSV}")
    
    # 預覽前 5 筆結果
    print("\n--- 匯出前 5 筆預覽 ---")
    print(summary_df.head().to_string(index=False))

if __name__ == "__main__":
    fetch_data_and_aggregate()
```
Phase 1：
挑選清單： 從 CSV 中找出那些一週只被呼叫幾次、且每次執行都秒殺（CPU、Memory 極低）的後台管理或內部看板報表。

Phase 2
挑選清單： 對 CSV 進行排序，找出 call_count 最高的前 10 名。如果這前 10 名同時出現在 max_cpu_time 的 Top 10 內，請直接跳過，往下遞補。
監控重點： 觀察 Trino 479 叢集的 CPU 執行緒利用率是否平穩，以及 Java Application 與 479 之間的 HikariCP 連線池狀態，確保高併發下連線不會斷開。

Phase 3
挑選清單： 將剩餘 95% 的普通模板全部一次寫入 ConfigMap。最後，針對那 10 個 max_cpu_time 與 max_memory 最高的巨型分析 SQL（大魔王），採取「一次上一隻」的策略，每放行一隻就觀察 1 小時。
監控重點： 密切盯緊 Trino 479 的 Coordinator OOM 監控、物理輸入讀取延遲（Physical Input Read Latencies）以及元數據快取狀況。

# Downstream API
1. DynamicConfig 讀取導流Config
```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: trino-router-config
  namespace: scmdp-ds 
data:
  routing.json: |
    {
      "v479": {
        "reportName1":true,
        "reportName2":true,
        "reportName3":true
      }
    }
```

VolumnMount
```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: my-java-app
spec:
  template:
    spec:
      containers:
      - name: app-container
        image: my-java-app:latest
        volumeMounts:
        - name: config-volume
          mountPath: /app/config  # 掛載到容器內的 /app/config 目錄
      volumes:
      - name: config-volume
        configMap:
          name: trino-router-config # 繫結剛才的 ConfigMap
```

```java
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.io.File;
import java.io.IOException;
import java.nio.file.*;
import java.util.Collections;
import java.util.Map;

@Component
public class TrinoDynamicRouter {

    private static final Logger logger = LoggerFactory.getLogger(TrinoDynamicRouter.class);
    private static final String CONFIG_PATH = "/app/config/routing.json";
    private static final String CONFIG_DIR = "/app/config";
    private final ObjectMapper objectMapper = new ObjectMapper();

    // 記憶體快照：存放允許走 479 的 reportName 集合 (使用 volatile 確保執行緒間的可見性)
    private volatile Map<String, Boolean> v479RouteMap = Collections.emptyMap();

    @PostConstruct
    public void init() {
        // 1. 啟動時先載入一次配置
        loadConfig();

        // 2. 啟動背景執行緒，監聽 K8s ConfigMap 的檔案變更事件
        Thread watchThread = new Thread(this::watchConfigChange);
        watchThread.setDaemon(true); // 設定為守護執行緒
        watchThread.setName("trino-config-watcher");
        watchThread.start();
    }

    /**
     * 核心路由判斷邏輯 (高效能 O(1) 查詢)
     * @param reportName SQL 模板名稱
     * @return true 代表走 479，false 代表走 435
     */
    public boolean shouldRouteToV479(String reportName) {
        if (reportName == null) {
            return false;
        }
        // 讀取當前的 Map 快照，並檢查該 reportName 是否在 v479 且值為 true
        return v479RouteMap.getOrDefault(reportName, false);
    }

    private synchronized void loadConfig() {
        try {
            File configFile = new File(CONFIG_PATH);
            if (configFile.exists()) {
                // 解析外層 JSON，並取出 "v479" 這一層的 Map
                Map<String, Map<String, Boolean>> rawConfig = objectMapper.readValue(
                        configFile, 
                        new TypeReference<Map<String, Map<String, Boolean>>>() {}
                );

                if (rawConfig != null && rawConfig.containsKey("v479")) {
                    this.v479RouteMap = rawConfig.get("v479");
                    logger.info("Successfully loaded Trino routing config. Active v479 report templates: {}", v479RouteMap.keySet());
                } else {
                    this.v479RouteMap = Collections.emptyMap();
                    logger.warn("Config file found but 'v479' key is missing. Routing all to 435.");
                }
            } else {
                logger.warn("Config file not found at {}, using default empty config.", CONFIG_PATH);
            }
        } catch (IOException e) {
            logger.error("Failed to load Trino routing config, keeping previous configuration.", e);
        }
    }

    private void watchConfigChange() {
        try (WatchService watchService = FileSystems.getDefault().newWatchService()) {
            Path path = Paths.get(CONFIG_DIR);
            // 監聽目錄的修改事件
            path.register(watchService, StandardWatchEventKinds.ENTRY_MODIFY);

            while (true) {
                WatchKey key = watchService.take(); // 阻塞等待 K8s 更新檔案
                for (WatchEvent<?> event : key.pollEvents()) {
                    if (event.kind() == StandardWatchEventKinds.ENTRY_MODIFY) {
                        logger.info("Detected ConfigMap change in K8s volume, reloading config...");
                        // 稍微沉睡 500ms，等待 K8s 將所有檔案 Symlink 切換完全
                        Thread.sleep(500); 
                        loadConfig();
                    }
                }
                if (!key.reset()) {
                    break;
                }
            }
        } catch (Exception e) {
            logger.error("Error occurred in Trino config watcher thread", e);
        }
    }
}
```

2. 調整實作，可以根據 reportName 選擇發送的 trino 版本

