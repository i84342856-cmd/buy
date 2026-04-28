package com.example.cryptotool.service.impl;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.example.cryptotool.entity.TradeLog;
import com.example.cryptotool.infrastructure.BitFlyerClient;
import com.example.cryptotool.model.TickData;
import com.example.cryptotool.model.enums.Symbol;
import com.example.cryptotool.model.enums.TimeFrame;
import com.example.cryptotool.model.response.ChartInitResponse;
import com.example.cryptotool.model.response.RealtimeUpdateDto;
import com.example.cryptotool.model.response.RealtimeUpdateDto.SignalType;
import com.example.cryptotool.repository.TradeLogRepository;
import com.example.cryptotool.service.MarketDataService;

import lombok.Data;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Slf4j
@Service
@RequiredArgsConstructor
public class MarketDataServiceImpl implements MarketDataService {

    private final TradeLogRepository tradeLogRepository;
    private final SimpMessagingTemplate messagingTemplate;
    private final BitFlyerClient bitFlyerClient;

    private final Map<String, Boolean> monitorSettings = new ConcurrentHashMap<>();
    private final Map<String, Boolean> strategySettings = new ConcurrentHashMap<>();
    private final Map<String, Position> activePositions = new ConcurrentHashMap<>();

    // インメモリでローソク足を管理 (Key: "BTC_JPY_M5" など)
    private final Map<String, List<ChartInitResponse.CandleData>> candleMap = new ConcurrentHashMap<>();

    @Data
    private static class Position {
        private final String side;
        private final double entryPrice;
        private final double size;
    }

    @Override
    public ChartInitResponse getInitialData(Symbol symbol, TimeFrame timeFrame) {
        String key = symbol.name() + "_" + timeFrame.name();
        
        // computeIfAbsentを使ってスッキリと初期化
        List<ChartInitResponse.CandleData> candles = candleMap.computeIfAbsent(key, k -> 
            initializeDummyCandles(symbol, timeFrame, key)
        );

        return ChartInitResponse.builder()
                .candles(candles)
                .ma5(calculateMaList(candles, 5))
                .ma10(calculateMaList(candles, 10))
                .ma25(calculateMaList(candles, 25))
                .ma50(calculateMaList(candles, 50))
                .ma75(calculateMaList(candles, 75))
                .ma100(calculateMaList(candles, 100))
                .build();
    }

    @Override
    public void processRealtimeTick(TickData tick) {
        // WebSocketから受信したTickを全時間足(M5, M15, M30...)のローソク足に振り分けて更新
        for (TimeFrame tf : TimeFrame.values()) {
            updateCandleAndEvaluate(tick, tf);
        }
    }

    private synchronized void updateCandleAndEvaluate(TickData tick, TimeFrame tf) {
        String key = tick.getSymbol().name() + "_" + tf.name();
        
        List<ChartInitResponse.CandleData> candles = candleMap.computeIfAbsent(key, k -> 
            initializeDummyCandles(tick.getSymbol(), tf, key)
        );

        long currentPeriod = (tick.getTimestamp() / tf.getSeconds()) * tf.getSeconds();
        ChartInitResponse.CandleData currentCandle = candles.get(candles.size() - 1);
        SignalType signal = SignalType.NONE;

        if (currentCandle.getTime() < currentPeriod) {
            // 時間を跨いだので新しい足を生成
            ChartInitResponse.CandleData newCandle = new ChartInitResponse.CandleData();
            newCandle.setTime(currentPeriod);
            newCandle.setOpen(tick.getPrice());
            newCandle.setHigh(tick.getPrice());
            newCandle.setLow(tick.getPrice());
            newCandle.setClose(tick.getPrice());
            newCandle.setVolume(0);
            
            // 前の足が「確定」したタイミングで自動売買の戦略評価を実行し、シグナルを受け取る
            if (candles.size() >= 50) { 
                ChartInitResponse.CandleData prevCandle = candles.get(candles.size() - 1);
                double ma5 = calculateSingleMA(candles, 5);
                double prevMa5 = calculateSingleMA(candles.subList(0, candles.size() - 1), 5);
                double ma25 = calculateSingleMA(candles, 25);
                double ma50 = calculateSingleMA(candles, 50);
                
                signal = evaluateStrategy(tick.getSymbol(), tf, prevCandle, candles.get(candles.size() - 2), ma5, prevMa5, ma25, ma50);
            }
            
            candles.add(newCandle);
            currentCandle = newCandle;
            
            // メモリ肥大化防止（最大1000本まで保持）
            if (candles.size() > 1000) candles.remove(0);
        } else {
            // 現在形成中の足を更新
            currentCandle.setHigh(Math.max(currentCandle.getHigh(), tick.getPrice()));
            currentCandle.setLow(Math.min(currentCandle.getLow(), tick.getPrice()));
            currentCandle.setClose(tick.getPrice());
        }

        // フロントエンド（チャート画面）へリアルタイム送信
        RealtimeUpdateDto updateDto = RealtimeUpdateDto.builder()
                .currentCandle(currentCandle)
                .currentMa5(calculateSingleMA(candles, 5))
                .currentMa10(calculateSingleMA(candles, 10))
                .currentMa25(calculateSingleMA(candles, 25))
                .currentMa50(calculateSingleMA(candles, 50))
                .currentMa75(calculateSingleMA(candles, 75))
                .currentMa100(calculateSingleMA(candles, 100))
                .signal(signal)
                .build();

        messagingTemplate.convertAndSend("/topic/" + key, updateDto);
    }

    // 戻り値を List<ChartInitResponse.CandleData> に変更し、ConcurrentModificationException を防ぐ
    private List<ChartInitResponse.CandleData> initializeDummyCandles(Symbol symbol, TimeFrame tf, String key) {
        List<ChartInitResponse.CandleData> initialCandles = new ArrayList<>();
        double basePrice;
        try {
            basePrice = bitFlyerClient.getMidPrice(symbol);
        } catch (Exception e) {
            basePrice = 10000000; 
        }
        
        long currentTime = System.currentTimeMillis() / 1000;
        long currentPeriod = (currentTime / tf.getSeconds()) * tf.getSeconds();

        // 過去100本分の価格を連続させるダミーデータを作成
        double lastClose = basePrice;
        for (int i = 100; i >= 0; i--) {
            long time = currentPeriod - ((long) i * tf.getSeconds());
            double open = lastClose; 
            
            double randPercent = (Math.random() - 0.5) * 0.001; 
            double close = open * (1.0 + randPercent);
            
            double high = Math.max(open, close) * (1.0 + Math.random() * 0.0005);
            double low = Math.min(open, close) * (1.0 - Math.random() * 0.0005); 
            
            initialCandles.add(ChartInitResponse.CandleData.builder()
                    .time(time).open(open).high(high).low(low).close(close).volume(1.0).build());
            
            lastClose = close;
        }
        return initialCandles;
    }

    private List<ChartInitResponse.MovingAverageData> calculateMaList(List<ChartInitResponse.CandleData> candles, int period) {
        List<ChartInitResponse.MovingAverageData> maList = new ArrayList<>();
        if (candles.size() < period) return maList;
        for (int i = period - 1; i < candles.size(); i++) {
            double sum = 0;
            for (int j = 0; j < period; j++) {
                sum += candles.get(i - j).getClose();
            }
            maList.add(new ChartInitResponse.MovingAverageData(candles.get(i).getTime(), sum / period));
        }
        return maList;
    }

    private double calculateSingleMA(List<ChartInitResponse.CandleData> candles, int period) {
        if (candles.size() < period) return 0.0;
        double sum = 0;
        for (int i = candles.size() - period; i < candles.size(); i++) {
            sum += candles.get(i).getClose();
        }
        return sum / period;
    }

    @Transactional
    public SignalType evaluateStrategy(Symbol symbol, TimeFrame timeFrame, 
                                 ChartInitResponse.CandleData currentCandle, ChartInitResponse.CandleData prevCandle,
                                 double ma5, double prevMa5, double ma25, double ma50) {
        
        String key = symbol.name() + "_" + timeFrame.name();
        
        // UIで該当通貨・時間足の監視がOFFなら何もしない
        if (!monitorSettings.getOrDefault(key, false)) return SignalType.NONE;
        
        Position pos = activePositions.get(key);
        double currentPrice = currentCandle.getClose();

        if (pos != null) {
            double slThreshold = getStopLossThreshold(timeFrame);
            boolean isLongLoss = pos.getSide().equals("LONG") && currentPrice <= pos.getEntryPrice() * (1.0 - slThreshold);
            boolean isShortLoss = pos.getSide().equals("SHORT") && currentPrice >= pos.getEntryPrice() * (1.0 + slThreshold);

            if (isLongLoss || isShortLoss) {
                executeTrade(symbol, timeFrame, pos.getSide().equals("LONG") ? "SELL" : "BUY", currentPrice, pos.getSize(), "強制損切り (" + (slThreshold * 100) + "%)", 1);
                activePositions.remove(key);
                return pos.getSide().equals("LONG") ? SignalType.SELL : SignalType.BUY; 
            }

            boolean isYinSen = currentCandle.getClose() < currentCandle.getOpen();
            boolean isYoSen = currentCandle.getClose() > currentCandle.getOpen();

            if (pos.getSide().equals("LONG") && isYinSen) {
                executeTrade(symbol, timeFrame, "SELL", currentPrice, pos.getSize(), "[LONG決済] 陰線確定", 1);
                activePositions.remove(key);
                return SignalType.SELL; 
            } else if (pos.getSide().equals("SHORT") && isYoSen) {
                executeTrade(symbol, timeFrame, "BUY", currentPrice, pos.getSize(), "[SHORT決済] 陽線確定", 1);
                activePositions.remove(key);
                return SignalType.BUY; 
            }
        }

        // 画面で「戦略1」がONになっている場合のみ発動
        if (activePositions.get(key) == null && strategySettings.getOrDefault("1", false)) {
            boolean crossedAboveMA5 = prevCandle.getClose() <= prevMa5 && currentCandle.getClose() > ma5;
            boolean crossedBelowMA5 = prevCandle.getClose() >= prevMa5 && currentCandle.getClose() < ma5;
            boolean isUptrend = ma25 > ma50;
            boolean isDowntrend = ma25 < ma50;
            double orderSize = 0.01;

            if (crossedAboveMA5 && isUptrend) {
                executeTrade(symbol, timeFrame, "BUY", currentPrice, orderSize, "🟢 [LONG] 5MA上抜け + 上昇トレンド", 1);
                activePositions.put(key, new Position("LONG", currentPrice, orderSize));
                return SignalType.BUY; 
            } 
            else if (crossedBelowMA5 && isDowntrend) {
                executeTrade(symbol, timeFrame, "SELL", currentPrice, orderSize, "🔴 [SHORT] 5MA下抜け + 下降トレンド", 1);
                activePositions.put(key, new Position("SHORT", currentPrice, orderSize));
                return SignalType.SELL; 
            }
        }
        
        return SignalType.NONE;
    }

    private void executeTrade(Symbol symbol, TimeFrame timeFrame, String side, double price, double size, String message, int strategy) {
        TradeLog tradeLog = new TradeLog();
        tradeLog.setTime(System.currentTimeMillis() / 1000);
        tradeLog.setSymbol(symbol.name());
        tradeLog.setTimeframe(timeFrame.name());
        tradeLog.setSide(side);
        tradeLog.setPrice(price);
        tradeLog.setSize(size);
        tradeLog.setMessage(message);
        tradeLog.setStrategy(strategy);

        tradeLogRepository.save(tradeLog);
        messagingTemplate.convertAndSend("/topic/trades", tradeLog);
        log.info("デモ約定: {} {} {} 価格:{} 理由:{}", symbol, timeFrame, side, price, message);
    }

    private double getStopLossThreshold(TimeFrame tf) {
        return switch (tf) {
            case M1 -> 0.002; case M5 -> 0.003; case M15 -> 0.005; 
            case M30 -> 0.010; case H1 -> 0.015; case D1 -> 0.030; default -> 0.01;
        };
    }

    @Override
    public List<TradeLog> getTradeHistory() { return tradeLogRepository.findTop100ByOrderByTimeDesc(); }
    @Override
    public List<TradeLog> getAllTradeHistory() { return tradeLogRepository.findAllByOrderByTimeDesc(); }
    @Override
    public List<TradeLog> getTradeLogsForChart(Symbol symbol, TimeFrame timeFrame) {
        return tradeLogRepository.findAllBySymbolAndTimeframeOrderByTimeAsc(symbol.name(), timeFrame.name());
    }
    @Override
    public Map<String, Boolean> getMonitorSettings() { return monitorSettings; }
    @Override
    public void updateMonitorSetting(String symbol, String timeframe, boolean active) {
        monitorSettings.put(symbol + "_" + timeframe, active);
    }
    @Override
    public Map<String, Boolean> getStrategySettings() { return strategySettings; }
    @Override
    public void updateStrategySetting(String id, boolean active) { strategySettings.put(id, active); }
}