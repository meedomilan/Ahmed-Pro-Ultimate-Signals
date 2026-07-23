# Ahmed Bollinger Futures LIVE v2.0

بوت مستقل لتنبيهات لمس Bollinger فقط على جميع عقود Binance USDⓈ-M Futures الدائمة المنتهية بـ USDT.

## الفريمات
- 15m
- 1h
- 4h
- 1d
- 1w

## السلوك
- يرسل فور اللمس أثناء تكوّن الشمعة، ولا ينتظر الإغلاق.
- رسالة واحدة لكل جهة داخل كل شمعة.
- مع بداية شمعة جديدة يسمح بتنبيه جديد.
- لا يرسل لمسات تاريخية حدثت قبل تشغيله.
- لا ينتقل إلى Spot.
- طابور Telegram واحد مع معالجة 429 و retry_after.

## Railway Variables
- TELEGRAM_BOT_TOKEN
- TELEGRAM_CHAT_ID
- PYTHONUNBUFFERED=1

## التشغيل
```bash
pip install -r requirements.txt
python -u main.py
```

## الاختبار
```bash
python -m unittest -v test_live.py
```

## ملاحظة
إذا أعاد Binance Futures خطأ HTTP 451، استخدم منطقة Railway مثل Singapore أو Europe. البوت يتوقف بوضوح ولا يستخدم Spot بدل Futures.
