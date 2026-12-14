package com.jdragon.aggregation.transformer.impl;

import cn.hutool.core.codec.Base64;
import com.jdragon.aggregation.commons.element.Column;
import com.jdragon.aggregation.commons.element.Record;
import com.jdragon.aggregation.commons.element.StringColumn;
import com.jdragon.aggregation.commons.exception.AggregationException;
import com.jdragon.aggregation.core.plugin.Transformer;
import com.jdragon.aggregation.core.transformer.TransformerExecutionOptions;
import com.jdragon.aggregation.transformer.TransformerErrorCode;
import lombok.SneakyThrows;
import org.apache.commons.lang3.StringUtils;

import java.nio.charset.Charset;
import java.util.Map;

/**
 * 3DES加密
 *
 * @Author jdragon
 * @Date 2026/3/27
 */
public class Des3Str extends Transformer {

    public Des3Str() {
        super.setTransformerName("3des_str");
    }

    @Override
    public Record evaluate(Record record, Object... paras) {
        return evaluate(record, Map.of(), paras);
    }

    @Override
    public Record evaluate(Record record, Map<String, Object> context, Object... paras) {
        TransformerExecutionOptions options = TransformerExecutionOptions.from(context);
        int columnIndex;
        String key;
        String option;
        try {
            if (paras.length != 3) {
                throw new RuntimeException("bm_3des_str paras must be 3");
            }
            columnIndex = (Integer) paras[0];
            key = paras[1].toString();
            option = paras[2].toString();
        } catch (Exception e) {
            throw AggregationException.asException(TransformerErrorCode.TRANSFORMER_ILLEGAL_PARAMETER, "Invalid transformer parameters");
        }

        Column column = record.getColumn(columnIndex);
        try {
            String oriValue = column.asString();
            if (oriValue == null || (!options.transformBlankValues() && StringUtils.isBlank(oriValue))) {
                return record;
            } else {
                //加密操作
                if ("encrypt".equals(option)) {
                    oriValue = encrypt(oriValue, key, options.charset());
                }//解密操作
                else if ("decrypt".equals(option)) {
                    oriValue = decrypt(oriValue, key, options.charset());
                }
                record.setColumn(columnIndex, new StringColumn(oriValue));
            }
        } catch (Exception e) {
            throw AggregationException.asException(TransformerErrorCode.TRANSFORMER_RUN_EXCEPTION, e.getMessage(), e);
        }
        return record;
    }

    //加密操作
    public static String encrypt(String content, String key) {
        return encrypt(content, key, Charset.defaultCharset());
    }

    @SneakyThrows
    private static String encrypt(String content, String key, Charset charset) {
        DESEDEEncryption desedeEncryption = new DESEDEEncryption();
        return Base64.encode(desedeEncryption.encrypt(Base64.decode(key), content.getBytes(charset)));
    }

    //解密操作
    public static String decrypt(String content, String key) {
        return decrypt(content, key, Charset.defaultCharset());
    }

    @SneakyThrows
    private static String decrypt(String content, String key, Charset charset) {
        DESEDEEncryption desedeEncryption = new DESEDEEncryption();
        byte[] bytes = desedeEncryption.decrypt(Base64.decode(key), Base64.decode(content));
        return new String(bytes, charset);
    }
}
