/*
 * IGinX - the polystore system with high performance
 * Copyright (C) Tsinghua University
 * TSIGinX@gmail.com
 *
 * This program is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License as published by the Free Software Foundation; either
 * version 3 of the License, or (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the GNU
 * Lesser General Public License for more details.
 *
 * You should have received a copy of the GNU Lesser General Public License
 * along with this program; if not, write to the Free Software Foundation,
 * Inc., 51 Franklin Street, Fifth Floor, Boston, MA  02110-1301, USA.
 */
package cn.edu.tsinghua.iginx.engine.shared.function.manager;

import static cn.edu.tsinghua.iginx.engine.shared.function.udf.utils.Constants.BLOCK_MODULES_METHOD;
import static cn.edu.tsinghua.iginx.engine.shared.function.udf.utils.Constants.IMPORT_SENTINEL_SCRIPT;
import static cn.edu.tsinghua.iginx.engine.shared.function.udf.utils.Constants.MODULES_TO_BLOCK;
import static cn.edu.tsinghua.iginx.engine.shared.function.udf.utils.Constants.TIMEOUT_SCRIPT;
import static cn.edu.tsinghua.iginx.engine.shared.function.udf.utils.Constants.TIMEOUT_WRAPPER;

import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.function.Function;
import javax.validation.constraints.NotNull;
import pemja.core.PythonInterpreter;
import pemja.core.PythonInterpreterConfig;

/**
 * 管理线程上的interpreter，存到ThreadLocal中以便随时随地取用
 *
 * <p>不管理interpreter的生命周期，生命周期管理在AbstractTaskThreadPoolExecutor中
 */
public class ThreadInterpreterManager {
  private static final ThreadLocal<PythonInterpreter> interpreterThreadLocal = new ThreadLocal<>();
  private static final ThreadLocal<PythonInterpreterConfig> configThreadLocal = new ThreadLocal<>();

  @NotNull
  public static PythonInterpreter getInterpreter() {
    PythonInterpreter interpreter = interpreterThreadLocal.get();
    if (interpreter == null) {
      if (configThreadLocal.get() == null) {
        setConfig(FunctionManager.getInstance().getConfig());
      }
      interpreter = new PythonInterpreter(configThreadLocal.get());
      initialize(interpreter);
      interpreterThreadLocal.set(interpreter);
    }
    return interpreterThreadLocal.get();
  }

  public static boolean isInterpreterSet() {
    return interpreterThreadLocal.get() != null;
  }

  public static void cleanupInterpreter() {
    PythonInterpreter interpreter = interpreterThreadLocal.get();
    interpreterThreadLocal.remove();
    configThreadLocal.remove();
    if (interpreter != null) {
      interpreter.close();
    }
  }

  public static void setConfig(@NotNull PythonInterpreterConfig config) {
    configThreadLocal.set(config);
  }

  public static boolean isConfigSet() {
    return configThreadLocal.get() != null;
  }

  public static void executeWithInterpreter(Consumer<PythonInterpreter> action) {
    PythonInterpreter interpreter = getInterpreter();
    action.accept(interpreter);
  }

  public static <T> T executeWithInterpreterAndReturn(Function<PythonInterpreter, T> action) {
    PythonInterpreter interpreter = getInterpreter();
    return action.apply(interpreter);
  }

  public static void exec(String command) {
    PythonInterpreter interpreter = getInterpreter();
    interpreter.exec(command);
  }

  @SuppressWarnings("unchecked")
  public static <T> T invokeMethodWithTimeout(
      long timeout,
      String obj,
      String function,
      List<List<Object>> data,
      List<Object> args,
      Map<String, Object> kvargs) {
    if (timeout <= 0) {
      return invokeMethod(obj, function, data, args, kvargs);
    }
    return (T)
        executeWithInterpreterAndReturn(
            interpreter -> {
              // Wrap the original object with TimeoutSafeWrapper.
              // All function calls on the wrapped instance will be automatically
              // managed with a timeout.
              interpreter.exec(String.format("from %s import %s", TIMEOUT_SCRIPT, TIMEOUT_WRAPPER));
              String safeObject = String.format("%s_safe_instance", obj);
              interpreter.exec(
                  String.format("%s=%s(%s, %d)", safeObject, TIMEOUT_WRAPPER, obj, timeout));
              return interpreter.invokeMethod(safeObject, function, data, args, kvargs);
            });
  }

  @SuppressWarnings("unchecked")
  public static <T> T invokeMethod(
      String obj,
      String function,
      List<List<Object>> data,
      List<Object> args,
      Map<String, Object> kvargs) {
    return (T)
        executeWithInterpreterAndReturn(
            interpreter -> interpreter.invokeMethod(obj, function, data, args, kvargs));
  }

  private static void initialize(PythonInterpreter interpreter) {
    // block dangerous modules dynamically
    interpreter.exec(
        String.format("from %s import %s", IMPORT_SENTINEL_SCRIPT, BLOCK_MODULES_METHOD));
    // Pemjax 0.2.4 caches a borrowed global callable in invoke(). Closing that interpreter can
    // release the function still owned by import_sentinel and corrupt the next interpreter.
    String blocked = "__iginx_blocked_modules";
    interpreter.set(blocked, MODULES_TO_BLOCK);
    try {
      interpreter.exec(BLOCK_MODULES_METHOD + "(" + blocked + ")");
    } finally {
      interpreter.exec("globals().pop('" + blocked + "', None)");
    }
  }
}
