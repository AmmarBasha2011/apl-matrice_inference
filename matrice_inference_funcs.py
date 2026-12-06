"""مولّد تلقائياً — مكتبة matrice_inference لـ APL.

مكتبة matrice_inference للغة APL.

كل الأسماء وُلّدت آلياً من معرّفات الحزمة الحقيقية matrice_inference، وتُرجم كل اسم إلى مسار
Python كامل. كل عنصر يشير إلى كائن Python حقيقي في الحزمة.
"""

import re

MATRICE_INFERENCE_FUNCS = {
    "ماتريك_ينفيرينك_ديبيندينسيس_تشيك": "matrice_inference.dependencies_check",
    "ماتريك_ينفيرينك_سيرفير_تدفق_اسينك_برودوسير_بول_اسينك_برودوسير_بول": "matrice_inference.server.stream.async_producer_pool.AsyncProducerPool",
    "ماتريك_ينفيرينك_سيرفير_تدفق_اسينك_برودوسير_بول_اسينك_برودوسير_بول_إيقاف": "matrice_inference.server.stream.async_producer_pool.AsyncProducerPool.stop",
    "ماتريك_ينفيرينك_سيرفير_تدفق_اسينك_برودوسير_بول_اسينك_برودوسير_بول_بدء": "matrice_inference.server.stream.async_producer_pool.AsyncProducerPool.start",
    "ماتريك_ينفيرينك_سيرفير_تدفق_اسينك_برودوسير_بول_اسينك_برودوسير_بول_جلب_ميتريكس": "matrice_inference.server.stream.async_producer_pool.AsyncProducerPool.get_metrics",
    "ماتريك_ينفيرينك_سيرفير_تدفق_اسينك_برودوسير_بول_اسينك_برودوسير_بول_حدّث_اناليتيكس_بوبليشير": "matrice_inference.server.stream.async_producer_pool.AsyncProducerPool.update_analytics_publisher",
    "ماتريك_ينفيرينك_سيرفير_تدفق_اسينك_برودوسير_بول_اسينك_برودوسير_بول_حدّث_تدفق_إعداد": "matrice_inference.server.stream.async_producer_pool.AsyncProducerPool.update_stream_config",
    "ماتريك_ينفيرينك_سيرفير_تدفق_اسينك_برودوسير_بول_اسينك_برودوسير_بول_حدّث_فرام_ذاكرة_مؤقتة": "matrice_inference.server.stream.async_producer_pool.AsyncProducerPool.update_frame_cache",
    "ماتريك_ينفيرينك_سيرفير_تدفق_اسينك_برودوسير_بول_اسينك_برودوسير_بول_حدّث_كاميرا_كونفيجس": "matrice_inference.server.stream.async_producer_pool.AsyncProducerPool.update_camera_configs",
    "ماتريك_ينفيرينك_سيرفير_تدفق_اسينك_برودوسير_بول_اسينك_برودوسير_بول_ريبلاك_كويوي": "matrice_inference.server.stream.async_producer_pool.AsyncProducerPool.replace_queue",
    "ماتريك_ينفيرينك_سيرفير_تدفق_اسينك_برودوسير_بول_اسينك_برودوسير_بول_ضبط_كويوي_ستوك_رد_نداء": "matrice_inference.server.stream.async_producer_pool.AsyncProducerPool.set_queue_stuck_callback",
    "ماتريك_ينفيرينك_سيرفير_تدفق_بوست_بروسيسينج_ماناجير_بوستبروسيسينج_وركير_بروسيس": "matrice_inference.server.stream.post_processing_manager.postprocessing_worker_process",
    "ماتريك_ينفيرينك_سيرفير_تدفق_بوست_بروسيسينج_ماناجير_مولتيبروسيس_بوست_بروسيسينج_بول": "matrice_inference.server.stream.post_processing_manager.MultiprocessPostProcessingPool",
    "ماتريك_ينفيرينك_سيرفير_تدفق_بوست_بروسيسينج_ماناجير_مولتيبروسيس_بوست_بروسيسينج_بول_إيقاف": "matrice_inference.server.stream.post_processing_manager.MultiprocessPostProcessingPool.stop",
    "ماتريك_ينفيرينك_سيرفير_تدفق_بوست_بروسيسينج_ماناجير_مولتيبروسيس_بوست_بروسيسينج_بول_بدء": "matrice_inference.server.stream.post_processing_manager.MultiprocessPostProcessingPool.start",
    "ماتريك_ينفيرينك_سيرفير_تدفق_بوست_بروسيسينج_ماناجير_مولتيبروسيس_بوست_بروسيسينج_بول_جلب_نتيجة": "matrice_inference.server.stream.post_processing_manager.MultiprocessPostProcessingPool.get_result",
    "ماتريك_ينفيرينك_سيرفير_تدفق_بوست_بروسيسينج_ماناجير_مولتيبروسيس_بوست_بروسيسينج_بول_سوبميت_تاسك": "matrice_inference.server.stream.post_processing_manager.MultiprocessPostProcessingPool.submit_task",
    "ماتريك_ينفيرينك_سيرفير_تدفق_فرام_ذاكرة_مؤقتة_ريديس_فرام_ذاكرة_مؤقتة": "matrice_inference.server.stream.frame_cache.RedisFrameCache",
    "ماتريك_ينفيرينك_سيرفير_تدفق_فرام_ذاكرة_مؤقتة_ريديس_فرام_ذاكرة_مؤقتة_أغلق_اسينك": "matrice_inference.server.stream.frame_cache.RedisFrameCache.close_async",
    "ماتريك_ينفيرينك_سيرفير_تدفق_فرام_ذاكرة_مؤقتة_ريديس_فرام_ذاكرة_مؤقتة_أغلق_كل_كلينتس": "matrice_inference.server.stream.frame_cache.RedisFrameCache.close_all_clients",
    "ماتريك_ينفيرينك_سيرفير_تدفق_فرام_ذاكرة_مؤقتة_ريديس_فرام_ذاكرة_مؤقتة_إيقاف": "matrice_inference.server.stream.frame_cache.RedisFrameCache.stop",
    "ماتريك_ينفيرينك_سيرفير_تدفق_فرام_ذاكرة_مؤقتة_ريديس_فرام_ذاكرة_مؤقتة_بدء": "matrice_inference.server.stream.frame_cache.RedisFrameCache.start",
    "ماتريك_ينفيرينك_سيرفير_تدفق_فرام_ذاكرة_مؤقتة_ريديس_فرام_ذاكرة_مؤقتة_بوت": "matrice_inference.server.stream.frame_cache.RedisFrameCache.put",
    "ماتريك_ينفيرينك_سيرفير_تدفق_فرام_ذاكرة_مؤقتة_ريديس_فرام_ذاكرة_مؤقتة_بوت_وفيرلي": "matrice_inference.server.stream.frame_cache.RedisFrameCache.put_overlay",
    "ماتريك_ينفيرينك_سيرفير_تدفق_فرام_ذاكرة_مؤقتة_ريديس_فرام_ذاكرة_مؤقتة_جلب_ميتريكس": "matrice_inference.server.stream.frame_cache.RedisFrameCache.get_metrics",
    "ماتريك_ينفيرينك_سيرفير_تدفق_وتيلس_إنشاء_اسينك_ريديس_كلينت": "matrice_inference.server.stream.utils.create_async_redis_client",
    "ماتريك_ينفيرينك_سيرفير_تدفق_وتيلس_تدفق_ميساج": "matrice_inference.server.stream.utils.StreamMessage",
    "ماتريك_ينفيرينك_سيرفير_تدفق_وتيلس_ريداكت_سينسيتيف": "matrice_inference.server.stream.utils.redact_sensitive",
    "ماتريك_ينفيرينك_سيرفير_تدفق_وتيلس_ريداكت_ورل": "matrice_inference.server.stream.utils.redact_url",
    "ماتريك_ينفيرينك_سيرفير_تدفق_وتيلس_كاميرا_إعداد": "matrice_inference.server.stream.utils.CameraConfig",
    "ماتريك_ينفيرينك_سيرفير_تدفق_وركير_ميتريكس_متري_حدّث": "matrice_inference.server.stream.worker_metrics.MetricUpdate",
    "ماتريك_ينفيرينك_سيرفير_تدفق_وركير_ميتريكس_متري_سنابشوت": "matrice_inference.server.stream.worker_metrics.MetricSnapshot",
    "ماتريك_ينفيرينك_سيرفير_تدفق_وركير_ميتريكس_مولتيبروسيس_ميتريكس_كوليكتور": "matrice_inference.server.stream.worker_metrics.MultiprocessMetricsCollector",
    "ماتريك_ينفيرينك_سيرفير_تدفق_وركير_ميتريكس_مولتيبروسيس_ميتريكس_كوليكتور_درين_كويوي": "matrice_inference.server.stream.worker_metrics.MultiprocessMetricsCollector.drain_queue",
    "ماتريك_ينفيرينك_سيرفير_تدفق_وركير_ميتريكس_مولتيبروسيس_ميتريكس_كوليكتور_سنابشوت_اند_ريسيت": "matrice_inference.server.stream.worker_metrics.MultiprocessMetricsCollector.snapshot_and_reset",
    "ماتريك_ينفيرينك_سيرفير_تدفق_وركير_ميتريكس_مولتيبروسيس_وركير_ميتريكس": "matrice_inference.server.stream.worker_metrics.MultiprocessWorkerMetrics",
    "ماتريك_ينفيرينك_سيرفير_تدفق_وركير_ميتريكس_مولتيبروسيس_وركير_ميتريكس_ريكورد_أسقط": "matrice_inference.server.stream.worker_metrics.MultiprocessWorkerMetrics.record_drop",
    "ماتريك_ينفيرينك_سيرفير_تدفق_وركير_ميتريكس_مولتيبروسيس_وركير_ميتريكس_ريكورد_ثراوغبوت": "matrice_inference.server.stream.worker_metrics.MultiprocessWorkerMetrics.record_throughput",
    "ماتريك_ينفيرينك_سيرفير_تدفق_وركير_ميتريكس_مولتيبروسيس_وركير_ميتريكس_ريكورد_لاتينسي": "matrice_inference.server.stream.worker_metrics.MultiprocessWorkerMetrics.record_latency",
    "ماتريك_ينفيرينك_سيرفير_تدفق_وركير_ميتريكس_مولتيبروسيس_وركير_ميتريكس_فلوش": "matrice_inference.server.stream.worker_metrics.MultiprocessWorkerMetrics.flush",
    "ماتريك_ينفيرينك_سيرفير_تدفق_وركير_ميتريكس_مولتيبروسيس_وركير_ميتريكس_مارك_اكتيف": "matrice_inference.server.stream.worker_metrics.MultiprocessWorkerMetrics.mark_active",
    "ماتريك_ينفيرينك_سيرفير_تدفق_وركير_ميتريكس_مولتيبروسيس_وركير_ميتريكس_مارك_يناكتيف": "matrice_inference.server.stream.worker_metrics.MultiprocessWorkerMetrics.mark_inactive",
    "ماتريك_ينفيرينك_سيرفير_تدفق_وركير_ميتريكس_وركير_ميتريكس": "matrice_inference.server.stream.worker_metrics.WorkerMetrics",
    "ماتريك_ينفيرينك_سيرفير_تدفق_وركير_ميتريكس_وركير_ميتريكس_إلى_سوماري_قاموس": "matrice_inference.server.stream.worker_metrics.WorkerMetrics.to_summary_dict",
    "ماتريك_ينفيرينك_سيرفير_تدفق_وركير_ميتريكس_وركير_ميتريكس_امسح_شاريد_ميتريكس": "matrice_inference.server.stream.worker_metrics.WorkerMetrics.clear_shared_metrics",
    "ماتريك_ينفيرينك_سيرفير_تدفق_وركير_ميتريكس_وركير_ميتريكس_جلب_شاريد": "matrice_inference.server.stream.worker_metrics.WorkerMetrics.get_shared",
    "ماتريك_ينفيرينك_سيرفير_تدفق_وركير_ميتريكس_وركير_ميتريكس_ريكورد_أسقط": "matrice_inference.server.stream.worker_metrics.WorkerMetrics.record_drop",
    "ماتريك_ينفيرينك_سيرفير_تدفق_وركير_ميتريكس_وركير_ميتريكس_ريكورد_ثراوغبوت": "matrice_inference.server.stream.worker_metrics.WorkerMetrics.record_throughput",
    "ماتريك_ينفيرينك_سيرفير_تدفق_وركير_ميتريكس_وركير_ميتريكس_ريكورد_لاتينسي": "matrice_inference.server.stream.worker_metrics.WorkerMetrics.record_latency",
    "ماتريك_ينفيرينك_سيرفير_تدفق_وركير_ميتريكس_وركير_ميتريكس_سنابشوت_اند_ريسيت": "matrice_inference.server.stream.worker_metrics.WorkerMetrics.snapshot_and_reset",
    "ماتريك_ينفيرينك_سيرفير_تدفق_وركير_ميتريكس_وركير_ميتريكس_ضبط_رونينج": "matrice_inference.server.stream.worker_metrics.WorkerMetrics.set_running",
    "ماتريك_ينفيرينك_سيرفير_تدفق_وركير_ميتريكس_وركير_ميتريكس_كومبوت_ينتيرفال_سوماري": "matrice_inference.server.stream.worker_metrics.WorkerMetrics.compute_interval_summary",
    "ماتريك_ينفيرينك_سيرفير_تدفق_وركير_ميتريكس_وركير_ميتريكس_مارك_اكتيف": "matrice_inference.server.stream.worker_metrics.WorkerMetrics.mark_active",
    "ماتريك_ينفيرينك_سيرفير_تدفق_وركير_ميتريكس_وركير_ميتريكس_مارك_يناكتيف": "matrice_inference.server.stream.worker_metrics.WorkerMetrics.mark_inactive",
    "ماتريك_ينفيرينك_سيرفير_تدفق_وركير_ميتريكس_وركير_ميتريكس_ميرج": "matrice_inference.server.stream.worker_metrics.WorkerMetrics.merge",
    "ماتريك_ينفيرينك_سيرفير_تدفق_ينفيرينك_وركير_مولتيبروسيس_ينفيرينك_بول": "matrice_inference.server.stream.inference_worker.MultiprocessInferencePool",
    "ماتريك_ينفيرينك_سيرفير_تدفق_ينفيرينك_وركير_مولتيبروسيس_ينفيرينك_بول_إيقاف": "matrice_inference.server.stream.inference_worker.MultiprocessInferencePool.stop",
    "ماتريك_ينفيرينك_سيرفير_تدفق_ينفيرينك_وركير_مولتيبروسيس_ينفيرينك_بول_بدء": "matrice_inference.server.stream.inference_worker.MultiprocessInferencePool.start",
    "ماتريك_ينفيرينك_سيرفير_تدفق_ينفيرينك_وركير_مولتيبروسيس_ينفيرينك_بول_جلب_نتيجة": "matrice_inference.server.stream.inference_worker.MultiprocessInferencePool.get_result",
    "ماتريك_ينفيرينك_سيرفير_تدفق_ينفيرينك_وركير_مولتيبروسيس_ينفيرينك_بول_سوبميت_تاسك": "matrice_inference.server.stream.inference_worker.MultiprocessInferencePool.submit_task",
    "ماتريك_ينفيرينك_سيرفير_تدفق_ينفيرينك_وركير_ينفيرينك_وركير_بروسيس": "matrice_inference.server.stream.inference_worker.inference_worker_process",
    "ماتريك_ينفيرينك_سيرفير_موديل_موديل_ماناجير_موديل_ماناجير": "matrice_inference.server.model.model_manager.ModelManager",
    "ماتريك_ينفيرينك_سيرفير_موديل_موديل_ماناجير_موديل_ماناجير_اسينك_باتش_ينفيرينك": "matrice_inference.server.model.model_manager.ModelManager.async_batch_inference",
    "ماتريك_ينفيرينك_سيرفير_موديل_موديل_ماناجير_موديل_ماناجير_اسينك_ينفيرينك": "matrice_inference.server.model.model_manager.ModelManager.async_inference",
    "ماتريك_ينفيرينك_سيرفير_موديل_موديل_ماناجير_موديل_ماناجير_باتش_ينفيرينك": "matrice_inference.server.model.model_manager.ModelManager.batch_inference",
    "ماتريك_ينفيرينك_سيرفير_موديل_موديل_ماناجير_موديل_ماناجير_جلب_موديل": "matrice_inference.server.model.model_manager.ModelManager.get_model",
    "ماتريك_ينفيرينك_سيرفير_موديل_موديل_ماناجير_موديل_ماناجير_سكال_دون": "matrice_inference.server.model.model_manager.ModelManager.scale_down",
    "ماتريك_ينفيرينك_سيرفير_موديل_موديل_ماناجير_موديل_ماناجير_سكال_وب": "matrice_inference.server.model.model_manager.ModelManager.scale_up",
    "ماتريك_ينفيرينك_سيرفير_موديل_موديل_ماناجير_موديل_ماناجير_ينسور_موديلس_لوديد": "matrice_inference.server.model.model_manager.ModelManager.ensure_models_loaded",
    "ماتريك_ينفيرينك_سيرفير_موديل_موديل_ماناجير_موديل_ماناجير_ينفيرينك": "matrice_inference.server.model.model_manager.ModelManager.inference",
}

MATRICE_INFERENCE_CONSTS = {
    "ماتريك_ينفيرينك_سيرفير_تدفق_اسينك_برودوسير_بول_KEY_DATA": "matrice_inference.server.stream.async_producer_pool.KEY_DATA",
    "ماتريك_ينفيرينك_سيرفير_تدفق_اسينك_برودوسير_بول_KEY_FRAME_ID": "matrice_inference.server.stream.async_producer_pool.KEY_FRAME_ID",
    "ماتريك_ينفيرينك_سيرفير_تدفق_اسينك_برودوسير_بول_KEY_INPUT_تدفق": "matrice_inference.server.stream.async_producer_pool.KEY_INPUT_STREAM",
    "ماتريك_ينفيرينك_سيرفير_تدفق_اسينك_برودوسير_بول_KEY_كاميرا_ID": "matrice_inference.server.stream.async_producer_pool.KEY_CAMERA_ID",
    "ماتريك_ينفيرينك_سيرفير_تدفق_اسينك_برودوسير_بول_KEY_ميساج_KEY": "matrice_inference.server.stream.async_producer_pool.KEY_MESSAGE_KEY",
    "ماتريك_ينفيرينك_سيرفير_تدفق_اسينك_برودوسير_بول_MAX_بيندينج_TASKS": "matrice_inference.server.stream.async_producer_pool.MAX_PENDING_TASKS",
    "ماتريك_ينفيرينك_سيرفير_تدفق_اسينك_برودوسير_بول_NUM_كونكورينت_باتشيس": "matrice_inference.server.stream.async_producer_pool.NUM_CONCURRENT_BATCHES",
    "ماتريك_ينفيرينك_سيرفير_تدفق_اسينك_برودوسير_بول_REDIS_MAX_كونيكتيونس": "matrice_inference.server.stream.async_producer_pool.REDIS_MAX_CONNECTIONS",
    "ماتريك_ينفيرينك_سيرفير_تدفق_اسينك_برودوسير_بول_SAVE_وفيرليس_WITH_SHM": "matrice_inference.server.stream.async_producer_pool.SAVE_OVERLAYS_WITH_SHM",
    "ماتريك_ينفيرينك_سيرفير_تدفق_اسينك_برودوسير_بول_USE_SHM": "matrice_inference.server.stream.async_producer_pool.USE_SHM",
    "ماتريك_ينفيرينك_سيرفير_تدفق_اسينك_برودوسير_بول_اسينك_برودوسير_بول_افتراضي_DB": "matrice_inference.server.stream.async_producer_pool.AsyncProducerPool.DEFAULT_DB",
    "ماتريك_ينفيرينك_سيرفير_تدفق_اسينك_برودوسير_بول_بيبيلين_BATCH_SIZE": "matrice_inference.server.stream.async_producer_pool.PIPELINE_BATCH_SIZE",
    "ماتريك_ينفيرينك_سيرفير_تدفق_اسينك_برودوسير_بول_تدفق_ماكسلين": "matrice_inference.server.stream.async_producer_pool.STREAM_MAXLEN",
    "ماتريك_ينفيرينك_سيرفير_تدفق_بوست_بروسيسينج_ماناجير_ASYNC_بوفير_SIZE": "matrice_inference.server.stream.post_processing_manager.ASYNC_BUFFER_SIZE",
    "ماتريك_ينفيرينك_سيرفير_تدفق_بوست_بروسيسينج_ماناجير_MAX_كونكورينت_TASKS": "matrice_inference.server.stream.post_processing_manager.MAX_CONCURRENT_TASKS",
    "ماتريك_ينفيرينك_سيرفير_تدفق_بوست_بروسيسينج_ماناجير_فيدير_POLL_مهلة": "matrice_inference.server.stream.post_processing_manager.FEEDER_POLL_TIMEOUT",
    "ماتريك_ينفيرينك_سيرفير_تدفق_فرام_ذاكرة_مؤقتة_FRAME_DEDUP_MAX_IDS": "matrice_inference.server.stream.frame_cache.FRAME_DEDUP_MAX_IDS",
    "ماتريك_ينفيرينك_سيرفير_تدفق_فرام_ذاكرة_مؤقتة_TYPE_تشيكينج": "matrice_inference.server.stream.frame_cache.TYPE_CHECKING",
    "ماتريك_ينفيرينك_سيرفير_تدفق_فرام_ذاكرة_مؤقتة_ريديس_فرام_ذاكرة_مؤقتة_افتراضي_MAX_كونيكتيونس": "matrice_inference.server.stream.frame_cache.RedisFrameCache.DEFAULT_MAX_CONNECTIONS",
    "ماتريك_ينفيرينك_سيرفير_تدفق_فرام_ذاكرة_مؤقتة_ريديس_فرام_ذاكرة_مؤقتة_افتراضي_TTL_ثوانٍ": "matrice_inference.server.stream.frame_cache.RedisFrameCache.DEFAULT_TTL_SECONDS",
    "ماتريك_ينفيرينك_سيرفير_تدفق_فرام_ذاكرة_مؤقتة_ريديس_فرام_ذاكرة_مؤقتة_افتراضي_بريفيكس": "matrice_inference.server.stream.frame_cache.RedisFrameCache.DEFAULT_PREFIX",
    "ماتريك_ينفيرينك_سيرفير_تدفق_فرام_ذاكرة_مؤقتة_ريديس_فرام_ذاكرة_مؤقتة_افتراضي_سوكيت_مهلة": "matrice_inference.server.stream.frame_cache.RedisFrameCache.DEFAULT_SOCKET_TIMEOUT",
    "ماتريك_ينفيرينك_سيرفير_تدفق_فرام_ذاكرة_مؤقتة_ريديس_فرام_ذاكرة_مؤقتة_افتراضي_كونيكت_مهلة": "matrice_inference.server.stream.frame_cache.RedisFrameCache.DEFAULT_CONNECT_TIMEOUT",
    "ماتريك_ينفيرينك_سيرفير_تدفق_وركير_ميتريكس_افتراضي_MAX_سامبليس": "matrice_inference.server.stream.worker_metrics.DEFAULT_MAX_SAMPLES",
    "ماتريك_ينفيرينك_سيرفير_تدفق_وركير_ميتريكس_مولتيبروسيس_وركير_ميتريكس_FLUSH_ITEM_ثريشولد": "matrice_inference.server.stream.worker_metrics.MultiprocessWorkerMetrics.FLUSH_ITEM_THRESHOLD",
    "ماتريك_ينفيرينك_سيرفير_تدفق_وركير_ميتريكس_مولتيبروسيس_وركير_ميتريكس_FLUSH_ينتيرفال_ثوانٍ": "matrice_inference.server.stream.worker_metrics.MultiprocessWorkerMetrics.FLUSH_INTERVAL_SECONDS",
    "ماتريك_ينفيرينك_سيرفير_تدفق_ينفيرينك_وركير_ASYNC_بوفير_SIZE": "matrice_inference.server.stream.inference_worker.ASYNC_BUFFER_SIZE",
    "ماتريك_ينفيرينك_سيرفير_تدفق_ينفيرينك_وركير_BATCH_SIZE": "matrice_inference.server.stream.inference_worker.BATCH_SIZE",
    "ماتريك_ينفيرينك_سيرفير_تدفق_ينفيرينك_وركير_BATCH_مهلة_MS": "matrice_inference.server.stream.inference_worker.BATCH_TIMEOUT_MS",
    "ماتريك_ينفيرينك_سيرفير_تدفق_ينفيرينك_وركير_FRAME_ستالينيس_MS": "matrice_inference.server.stream.inference_worker.FRAME_STALENESS_MS",
    "ماتريك_ينفيرينك_سيرفير_تدفق_ينفيرينك_وركير_MAX_ادابتيف_BATCH": "matrice_inference.server.stream.inference_worker.MAX_ADAPTIVE_BATCH",
    "ماتريك_ينفيرينك_سيرفير_تدفق_ينفيرينك_وركير_MAX_كونكورينت_SYNC_باتشيس": "matrice_inference.server.stream.inference_worker.MAX_CONCURRENT_SYNC_BATCHES",
    "ماتريك_ينفيرينك_سيرفير_تدفق_ينفيرينك_وركير_MAX_ينفليغت_باتشيس": "matrice_inference.server.stream.inference_worker.MAX_INFLIGHT_BATCHES",
    "ماتريك_ينفيرينك_سيرفير_تدفق_ينفيرينك_وركير_MIN_BATCH_SIZE": "matrice_inference.server.stream.inference_worker.MIN_BATCH_SIZE",
    "ماتريك_ينفيرينك_سيرفير_تدفق_ينفيرينك_وركير_MIN_ادابتيف_BATCH": "matrice_inference.server.stream.inference_worker.MIN_ADAPTIVE_BATCH",
    "ماتريك_ينفيرينك_سيرفير_تدفق_ينفيرينك_وركير_SYNC_MODE_ثريد_POOL_SIZE": "matrice_inference.server.stream.inference_worker.SYNC_MODE_THREAD_POOL_SIZE",
    "ماتريك_ينفيرينك_سيرفير_تدفق_ينفيرينك_وركير_ادابتيف_ثريشولد_HIGH": "matrice_inference.server.stream.inference_worker.ADAPTIVE_THRESHOLD_HIGH",
    "ماتريك_ينفيرينك_سيرفير_تدفق_ينفيرينك_وركير_ادابتيف_ثريشولد_LOW": "matrice_inference.server.stream.inference_worker.ADAPTIVE_THRESHOLD_LOW",
    "ماتريك_ينفيرينك_سيرفير_تدفق_ينفيرينك_وركير_فيدير_POLL_مهلة": "matrice_inference.server.stream.inference_worker.FEEDER_POLL_TIMEOUT",
    "ماتريك_ينفيرينك_سيرفير_تدفق_ينفيرينك_وركير_ينابل_DROP_ON_باكبريسور": "matrice_inference.server.stream.inference_worker.ENABLE_DROP_ON_BACKPRESSURE",
    "ماتريك_ينفيرينك_سيرفير_تدفق_ينفيرينك_وركير_ينابل_ادابتيف_BATCH": "matrice_inference.server.stream.inference_worker.ENABLE_ADAPTIVE_BATCH",
    "ماتريك_ينفيرينك_سيرفير_تدفق_ينفيرينك_وركير_ينفيرينك_مهلة_ثوانٍ": "matrice_inference.server.stream.inference_worker.INFERENCE_TIMEOUT_SECONDS",
}

IMPORT_MODULES = ['matrice_inference', 'matrice_inference.server.model.model_manager', 'matrice_inference.server.stream.async_producer_pool', 'matrice_inference.server.stream.frame_cache', 'matrice_inference.server.stream.inference_worker', 'matrice_inference.server.stream.post_processing_manager', 'matrice_inference.server.stream.utils', 'matrice_inference.server.stream.worker_metrics']
IMPORT_CHECK = r"(?<![\w.])(?:matrice_inference)\."
IMPORT_STATEMENT = "import " + ", ".join(IMPORT_MODULES)

MATRICE_INFERENCE_HELP = [
    "# matrice_inference - مكتبة matrice_inference للغة APL",
]

_MATRICE_INFERENCE_TOKEN = re.compile(
    r"(?P<dot>\.)?"
    r"(?P<word>(?!\d)[\w\u064B-\u065F\u0670]+)"
    r"(?P<open>\s*\()?"
)

USER_NAMES = set()


def _matrice_inference_replace(match):
    dot = match.group("dot")
    word = match.group("word")
    open_paren = match.group("open")
    if word in USER_NAMES:
        return match.group(0)
    if dot:
        return match.group(0)
    if word in MATRICE_INFERENCE_CONSTS:
        return MATRICE_INFERENCE_CONSTS[word]
    if word in MATRICE_INFERENCE_FUNCS:
        return MATRICE_INFERENCE_FUNCS[word] + (open_paren or "")
    return match.group(0)


def MATRICE_INFERENCE_SUBSTITUTE(text):
    """يترجم كلمات المكتبة في نص واحد ويُرجع المترجم."""
    if not text:
        return text
    return _MATRICE_INFERENCE_TOKEN.sub(_matrice_inference_replace, text)
