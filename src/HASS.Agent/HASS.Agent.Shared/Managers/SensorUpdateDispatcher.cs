using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using HASS.Agent.Shared.Models.HomeAssistant;
using Serilog;

namespace HASS.Agent.Shared.Managers
{
    /// <summary>
    /// Runs sensor updates in the background, so the sensor loop never waits for a single sensor
    /// </summary>
    /// <remarks>
    /// Sensors read Windows APIs (WMI, Bluetooth, audio, ..) that can take long or block for good.
    /// Each sensor has at most one update running, and at most <see cref="MaxConcurrentUpdates"/> run at the same time.
    /// An update that outlives <see cref="HangTimeout"/> gives up its slot and its sensor is skipped until it returns:
    /// a blocked Windows call can't be cancelled, so it keeps its thread, but it can't stall the other sensors.
    /// </remarks>
    public sealed class SensorUpdateDispatcher
    {
        public const int MaxConcurrentUpdates = 4;
        public static readonly TimeSpan HangTimeout = TimeSpan.FromSeconds(60);

        private sealed class RunningUpdate
        {
            public volatile bool Hanging;

            // completes when the update has finished and been logged, never faults
            public Task Tracking = Task.CompletedTask;
        }

        private readonly SemaphoreSlim _slots = new(MaxConcurrentUpdates, MaxConcurrentUpdates);

        // updates still running, keyed by sensor instance: a replaced sensor starts fresh
        private readonly ConcurrentDictionary<AbstractDiscoverable, RunningUpdate> _running = new(ReferenceEqualityComparer.Instance);

        /// <summary>
        /// Starts the sensor's update in the background, unless its previous update is still running
        /// </summary>
        /// <remarks>
        /// Waits only for a free slot, which is never longer than the hang timeout.
        /// </remarks>
        public async Task DispatchAsync(AbstractDiscoverable sensor, Func<Task> update)
        {
            if (_running.ContainsKey(sensor))
                return;

            await _slots.WaitAsync();

            RunningUpdate running = new();
            if (!_running.TryAdd(sensor, running))
            {
                _slots.Release();
                return;
            }

            // run it on the thread pool, so an update that blocks synchronously can't block the sensor loop
            running.Tracking = TrackAsync(sensor, running, Task.Run(update));
        }

        /// <summary>
        /// Waits until the running updates have finished, leaving out the hanging ones
        /// </summary>
        /// <returns>false if updates were still running when the timeout passed</returns>
        public bool WaitForRunningUpdates(TimeSpan timeout)
        {
            Task[] running = _running.Values.Where(update => !update.Hanging).Select(update => update.Tracking).ToArray();
            if (running.Length == 0)
                return true;

            return Task.WaitAll(running, timeout);
        }

        private async Task TrackAsync(AbstractDiscoverable sensor, RunningUpdate running, Task updateTask)
        {
            Stopwatch runningTimer = Stopwatch.StartNew();

            try
            {
                try
                {
                    await updateTask.WaitAsync(HangTimeout).ConfigureAwait(false);
                }
                catch (TimeoutException) when (!updateTask.IsCompleted)
                {
                    // give up the slot, so a few hanging sensors can't take all of them
                    running.Hanging = true;
                    _slots.Release();

                    Log.Warning("[SENSORS] [{name}] Update didn't finish within {timeout} seconds, skipping this sensor until it does", sensor.EntityName, HangTimeout.TotalSeconds);

                    await updateTask.ConfigureAwait(false);

                    Log.Information("[SENSORS] [{name}] Update finished after {seconds} seconds, resuming this sensor", sensor.EntityName, (int)runningTimer.Elapsed.TotalSeconds);
                }
            }
            catch (Exception ex)
            {
                Log.Error("[SENSORS] [{name}] Update failed after {seconds} seconds: {err}", sensor.EntityName, (int)runningTimer.Elapsed.TotalSeconds, ex.Message);
            }
            finally
            {
                _running.TryRemove(sensor, out _);
                if (!running.Hanging)
                    _slots.Release();
            }
        }
    }
}
