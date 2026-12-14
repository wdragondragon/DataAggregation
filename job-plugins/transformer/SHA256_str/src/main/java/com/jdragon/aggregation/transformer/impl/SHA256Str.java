package com.jdragon.aggregation.transformer.impl;

import com.jdragon.aggregation.commons.element.Column;
import com.jdragon.aggregation.commons.element.Record;
import com.jdragon.aggregation.commons.element.StringColumn;
import com.jdragon.aggregation.commons.exception.AggregationException;
import com.jdragon.aggregation.core.plugin.Transformer;
import com.jdragon.aggregation.core.transformer.TransformerExecutionOptions;
import com.jdragon.aggregation.transformer.TransformerErrorCode;
import org.apache.commons.lang3.StringUtils;

import java.io.UnsupportedEncodingException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Map;

/**
 * <p>
 * <p>SHA256加密
 * </p>
 *
 * @author jdragon
 * @since 2026/3/27
 */
public class SHA256Str extends Transformer {

   public SHA256Str() {
      super.setTransformerName("SHA256_str");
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
      try {
         if (paras.length != 2) {
            throw new RuntimeException("SHA256_str paras must be 2");
         }
         columnIndex = (Integer) paras[0];
         key = paras[1].toString();
      } catch (Exception e) {
         throw AggregationException.asException(TransformerErrorCode.TRANSFORMER_ILLEGAL_PARAMETER, "Invalid transformer parameters");
      }

      Column column = record.getColumn(columnIndex);
      try {
         String oriValue = column.asString();
         if (oriValue == null || (!options.transformBlankValues() && StringUtils.isBlank(oriValue))) {
            return record;
         } else {
            if (StringUtils.isBlank(key)) {
               oriValue = getSHA256StrJava(oriValue);
            } else {
               oriValue = getSHA256StrJava(oriValue + key);
            }
            record.setColumn(columnIndex, new StringColumn(oriValue));
         }
      } catch (Exception e) {
         throw AggregationException.asException(TransformerErrorCode.TRANSFORMER_RUN_EXCEPTION, e.getMessage(), e);
      }
      return record;
   }

   /**
    * 利用java原生的摘要实现SHA256加密
    *
    * @param str 加密后的报文
    * @return
    */
   public static String getSHA256StrJava(String str) {
      MessageDigest messageDigest;
      String encodeStr = "";
      try {
         messageDigest = MessageDigest.getInstance("SHA-256");
         messageDigest.update(str.getBytes("UTF-8"));
         encodeStr = byte2Hex(messageDigest.digest());
      } catch (NoSuchAlgorithmException e) {
         e.printStackTrace();
      } catch (UnsupportedEncodingException e) {
         e.printStackTrace();
      }
      return encodeStr;
   }

   /**
    * 将byte转为16进制
    *
    * @param bytes
    * @return
    */
   private static String byte2Hex(byte[] bytes) {
      StringBuffer stringBuffer = new StringBuffer();
      String temp = null;
      for (int i = 0; i < bytes.length; i++) {
         temp = Integer.toHexString(bytes[i] & 0xFF);
         if (temp.length() == 1) {
            //1得到一位的进行补0操作
            stringBuffer.append("0");
         }
         stringBuffer.append(temp);
      }
      return stringBuffer.toString();
   }
}
