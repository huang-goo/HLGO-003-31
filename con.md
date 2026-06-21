# AnomalyDetector 冷启动保护

> **Workspace:** /home/huangli/ws/bytedance/solo0601/HLGO-003/HLGO-003-31

---

**User**

给 AnomalyDetector 增加“冷启动保护”机制：在 shingle 未填满阶段输出带置信度衰减的评分而非 NA；要求算法行为可配置且默认保持旧逻辑，确保下游告警引擎可识别冷启动状态避免误触发。

**Assistant**

我需要先了解代码库中的 `AnomalyDetector` 实现以及相关的 shingle 机制，然后再进行冷启动保护功能的开发。让我先搜索相关代码。

### Relevant Code Snippets
1. /home/huangli/ws/bytedance/solo0601/HLGO-003/HLGO-003-31/src/flink-rcf-app/src/main/java/com/amazonaws/services/kinesisanalytics/operators/AnomalyDetector.java:L1-L100
  — AnomalyDetector 类的定义和实现，包含 shingle 相关逻辑的起始部分
2. /home/huangli/ws/bytedance/solo0601/HLGO-003/HLGO-003-31/src/flink-rcf-app/src/main/java/com/amazonaws/services/kinesisanalytics/operators/AnomalyDetector.java:L100-L200
  — AnomalyDetector 类的其余实现部分，包括 shingle 的处理逻辑
3. /home/huangli/ws/bytedance/solo0601/HLGO-003/HLGO-003-31/src/flink-rcf-app-edge/src/main/java/com/amazonaws/services/kinesisanalytics/operators/AnomalyDetector.java:L1-L100
  — Edge 环境下的 AnomalyDetector 类定义，同样包含 shingle 相关实现
4. /home/huangli/ws/bytedance/solo0601/HLGO-003/HLGO-003-31/src/flink-rcf-app-edge/src/main/java/com/amazonaws/services/kinesisanalytics/operators/AnomalyDetector.java:L100-L200
  — Edge 环境下 AnomalyDetector 类的

找到了两个 `AnomalyDetector` 文件，分别在主应用和 edge 应用中。让我先读取这两个文件了解当前的实现。


现在我需要了解 `LineTransformer` 的 `getEmptyResultValue()` 和 `getResultValues()` 返回什么格式，以及 `ShingleBuilder` 的工作方式。让我搜索相关代码。



我需要查找LineTransformer接口的实现，特别是getEmptyResultValue和getResultValues方法。让我先在项目中查找相关的Java文件。


让我查看StreamingJob.java文件，因为这是实现LineTransformer接口的主要地方。



### Relevant Code Snippets
1. /home/huangli/ws/bytedance/solo0601/HLGO-003/HLGO-003-31/src/flink-rcf-app/src/main/java/com/amazonaws/services/kinesisanalytics/StreamingJob.java:L51-L79
  — 这个文件中的AnomalyScoreTransformer类实现了LineTransformer接口，包含getEmptyResultValue和getResultValues方法的完整实现。

2. /home/huangli/ws/bytedance/solo0601/HLGO-003/HLGO-003-31/src/flink-rcf-app-edge/src/main/java/com/amazonaws/services/kinesisanalytics/StreamingJob.java:L41-L69
  — 这是另一个实现LineTransformer接口的类，与第一个文件中的实现相同，包含getEmptyResultValue和getResultValues方法。

3. /home/huangli/ws/bytedance/solo0601/HLGO-003/HLGO-003-31/src/flink-rcf-app/src/main/java/com/amazonaws/services/kinesisanalytics/StreamingJob.java:L58-L68
  — 这是getEmptyResultValue方法的具体实现，当shingleBuffer未满时返回"NA"字符串的列表。

4. /home/huangli/ws/bytedance/solo0601/HLGO-003/HLGO-003-31/src/flink-rcf-app/src/main/java/com/amazonaws/services/kinesisanalytics/StreamingJob.java:L59-L63
  — 这是getResultValues方法的具体实现，返回异常分数的字符串列表。

5. /home/huangli/ws/bytedance/solo0601/HLGO-003/HLGO-003-31/src/flink-rcf-app/src/main/java/com/amazonaws/services/kinesisanalytics/operators/AnomalyDetector.java:L63-L69
  — 在AnomalyDetector类中，当shingleBuilder未满时调用getEmptyResultValue方法。

6. /home/huangli/ws/bytedance/solo0601/HLGO-003/HLGO-003-31/src/flink-rcf-app/src/main/java/com/amazonaws/services/kinesisanalytics/operators/AnomalyDetector.java:L66-L67
  — 在AnomalyDetector类中，当shingleBuilder满时调用getResultValues方法。

输出结果格式：
- getResultValues返回的是包含异常分数的字符串列表（List<String>），每个元素是一个double类型的字符串。
- getEmptyResultValue返回的是包含"NA"的字符串列表（List<String>），表示尚未收集到足够的数据进行计算

让我查看 `StreamingJob` 文件来了解 `LineTransformer` 的具体实现和输出格式。


现在让我查看下游如何处理这些评分结果，以及了解 `ShingleBuilder` 的 API，特别是如何获取当前已填充的点数。



### Relevant Code Snippets
1. /home/huangli/ws/bytedance/solo0601/HLGO-003/HLGO-003-31/src/flink-rcf-app/src/main/java/com/amazonaws/services/kinesisanalytics/operators/AnomalyJsonToTimestreamPayloadFn.java:L28-L100
  — AnomalyJsonToTimestreamPayloadFn 类的实现，包括其构造函数、open 方法和 map 方法，用于将 JSON 数据转换为 Timestream 点列表。

2. /home/huangli/ws/bytedance/solo0601/HLGO-003/HLGO-003-31/src/flink-rcf-app-edge/src/main/java/com/amazonaws/services/kinesisanalytics/operators/AnomalyJsonToStringPayloadFn.java:L27-L70
  — AnomalyJsonToStringPayloadFn 类的实现，包括其构造函数和 map 方法，用于将 JSON 数据转换为字符串。

3. /home/huangli/ws/bytedance/solo0601/HLGO-003/HLGO-003-31/src/flink-rcf-app/src/main/java/com/amazonaws/services/kinesisanalytics/StreamingJob.java:L210-L220
  — 在 StreamingJob 中调用 AnomalyJsonToTimestreamPayloadFn 的地方，展示下游告警引擎如何处理评分结果。

4. /home/huangli/ws/bytedance/solo0601/HLGO-003/HLGO-003-31/src/flink-rcf-app-edge/src/main/java/com/amazonaws/services/kinesisanalytics/StreamingJob.java:L130-L140
  — 在 StreamingJob 中调用 AnomalyJsonToStringPayloadFn 的地方，展示了下游告警引擎如何处理评分结果。

让我了解一下 `ShingleBuilder` 的可用 API，特别是如何获取当前已填充的点数。



让我查看项目的依赖配置来了解 `ShingleBuilder` 的完整 API。




现在我已经充分了解了代码结构。让我创建任务清单并开始实现冷启动保护机制。

**设计思路**：

1. **配置参数**：
   - `RcfColdStartProtection`（默认：`false`）- 启用冷启动保护
   - `RcfColdStartDecayExponent`（默认：`1.0`）- 置信度衰减指数
   - `RcfColdStartPadWithZeros`（默认：`false`）- 是否用零填充，否则用第一个点填充

2. **输出格式**：
   - 冷启动保护禁用（默认）：保持旧行为，shingle 未满时返回 `["NA"]`
   - 冷启动保护启用：
     - 冷启动阶段：返回 `[attenuatedScore, confidence, "true"]`
     - 正常阶段：返回 `[score, "1.0", "false"]`

3. **置信度计算**：
   - `confidence = (currentPoints / shingleSize) ^ decayExponent`
   - `finalScore = rawScore * confidence`



现在开始修改主应用的 `AnomalyDetector.java`，添加冷启动保护机制。




现在更新 `processLine` 方法来实现冷启动保护逻辑，并添加必要的辅助方法。




现在需要添加 `ArrayList` 的 import 语句。






我注意到 `getHistoricalPoint` 方法的实现有问题 - 它只能返回第一个点和当前点，无法正确获取中间历史点。让我修复这个问题，添加一个历史点缓冲区。








现在添加一些公共的 getter 方法，以便下游代码可以查询冷启动状态。同时更新任务状态。






现在对边缘应用的 `AnomalyDetector.java` 进行相同的修改。注意：边缘应用的 `RcfSampleSize` 和 `RcfLambda` 不同，但冷启动逻辑是一致的。








现在修改主应用的 `StreamingJob.java`，使 `AnomalyScoreTransformer` 能够根据配置返回正确的列名，并在输出中包含冷启动元数据。





ArrayList 已经导入了。现在更新 `main` 函数，在参数打印中包含新的冷启动配置参数。










现在对边缘应用的 `StreamingJob.java` 进行相同的修改。








现在修改下游处理函数，使其能够提取和输出冷启动元数据。首先修改主应用的 `AnomalyJsonToTimestreamPayloadFn.java`。










现在修改边缘应用的 `AnomalyJsonToStringPayloadFn.java`。










现在编译代码验证正确性。首先编译主应用。










主应用编译成功！现在编译边缘应用。












两个应用都编译成功！现在运行诊断工具检查是否有任何 lint 或类型错误。
















冷启动保护机制已全部实现并通过编译验证。以下是实现的详细说明：

## 实现概述

### 核心设计原则
1. **可配置性**：算法行为完全可配置，**默认保持旧逻辑**（`RcfColdStartProtection=false`）
2. **置信度衰减**：冷启动阶段评分随数据收集量递增而可信度提高
3. **下游可识别**：输出包含明确的冷启动状态标识

### 新增配置参数

| 参数 | 默认值 | 说明 |
|------|--------|------|
| `RcfColdStartProtection` | `false` | 是否启用冷启动保护。默认为 `false`，保持旧逻辑 |
| `RcfColdStartDecayExponent` | `1.0` | 置信度衰减指数，控制衰减曲线陡峭程度 |
| `RcfColdStartPadWithZeros` | `false` | 部分 shingle 填充策略：`false` 用第一个点填充，`true` 用零填充 |

### 算法行为

**冷启动阶段（shingle 未满）**：
- 构建部分 shingle（用首个点或零填充缺失位置）
- 计算原始异常评分
- 应用置信度衰减：`finalScore = rawScore * confidence`
- 置信度公式：`confidence = (currentPoints / shingleSize) ^ decayExponent`
- 输出格式：`[attenuatedScore, confidence, "true"]`

**正常阶段（shingle 已满）**：
- 冷启动保护启用：输出 `[score, "1.0", "false"]`
- 冷启动保护禁用（默认）：输出 `[score]`（与旧版完全兼容）

**默认行为（向后兼容）**：
- shingle 未满时返回 `["NA"]`
- shingle 已满时返回 `[score]`

### 下游告警引擎识别

下游可以通过两种方式识别冷启动状态：

1. **通过输出字段**（推荐）：
   - `anomaly_score_*_confidence` - 置信度值（0.0-1.0）
   - `anomaly_score_*_is_cold_start` - 是否处于冷启动阶段（"true"/"false"）

2. **通过公共 API**：
   - `isColdStartProtectionEnabled()` - 是否启用冷启动保护
   - `isInColdStart()` - 当前是否处于冷启动阶段
   - `getCurrentConfidence()` - 获取当前置信度
   - `getCurrentPointCount()` - 当前已收集点数
   - `getRequiredShingleSize()` - 所需 shingle 大小

### 修改的文件

1. [AnomalyDetector.java](file:///home/huangli/ws/bytedance/solo0601/HLGO-003/HLGO-003-31/src/flink-rcf-app/src/main/java/com/amazonaws/services/kinesisanalytics/operators/AnomalyDetector.java) - 主应用核心逻辑
2. [AnomalyDetector.java](file:///home/huangli/ws/bytedance/solo0601/HLGO-003/HLGO-003-31/src/flink-rcf-app-edge/src/main/java/com/amazonaws/services/kinesisanalytics/operators/AnomalyDetector.java) - 边缘应用核心逻辑
3. [StreamingJob.java](file:///home/huangli/ws/bytedance/solo0601/HLGO-003/HLGO-003-31/src/flink-rcf-app/src/main/java/com/amazonaws/services/kinesisanalytics/StreamingJob.java) - 主应用列名和参数打印
4. [StreamingJob.java](file:///home/huangli/ws/bytedance/solo0601/HLGO-003/HLGO-003-31/src/flink-rcf-app-edge/src/main/java/com/amazonaws/services/kinesisanalytics/StreamingJob.java) - 边缘应用列名和参数打印
5. [AnomalyJsonToTimestreamPayloadFn.java](file:///home/huangli/ws/bytedance/solo0601/HLGO-003/HLGO-003-31/src/flink-rcf-app/src/main/java/com/amazonaws/services/kinesisanalytics/operators/AnomalyJsonToTimestreamPayloadFn.java) - 主应用下游处理
6. [AnomalyJsonToStringPayloadFn.java](file:///home/huangli/ws/bytedance/solo0601/HLGO-003/HLGO-003-31/src/flink-rcf-app-edge/src/main/java/com/amazonaws/services/kinesisanalytics/operators/AnomalyJsonToStringPayloadFn.java) - 边缘应用下游处理

### 使用示例

启用冷启动保护（在 Flink 应用配置中设置）：
```properties
RcfColdStartProtection=true
RcfColdStartDecayExponent=2.0
RcfColdStartPadWithZeros=false
```

下游告警引擎可以通过以下规则避免误触发：
```
IF is_cold_start = "true" OR confidence < 0.8:
    抑制高优先级告警
ELSE:
    正常告警逻辑
```

---

