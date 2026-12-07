# analyze_results.py
import os
import pandas as pd
import matplotlib
matplotlib.use("Agg")  # langsung simpan gambar tanpa membuka jendela GUI
import matplotlib.pyplot as plt
import config

RESULT_DIR = "results"


def load_csv_safe(filename, expected_cols=None):
    path = os.path.join(config.LOG_DIR, filename)
    if not os.path.exists(path) or os.path.getsize(path) == 0:
        return pd.DataFrame(columns=expected_cols if expected_cols else [])

    df = pd.read_csv(path)
    # Jika baris pertama ternyata data (bukan header), baca ulang & perbaiki file CSV mentah
    if expected_cols and expected_cols[0] not in df.columns:
        df = pd.read_csv(path, header=None, names=expected_cols)
        df.to_csv(path, index=False)
        print(f"[INFO] Header CSV mentah diperbaiki otomatis: {path}")
    return df


def analyze():
    os.makedirs(RESULT_DIR, exist_ok=True)

    runs_df = load_csv_safe("experiment_runs.csv", [
        "run_id", "scenario", "direction", "step", "prefix",
        "target_count", "rate_per_sec", "payload_bytes", "start_ts", "end_ts"
    ])
    if runs_df.empty:
        print("ERROR: File logs/experiment_runs.csv kosong atau belum ada.")
        print("Jalankan dulu: python run_experiment.py --scenario all --payload-bytes 1024")
        return

    mqtt_pub = load_csv_safe("mqtt_pub_log.csv", ["sent_ts", "message_id", "sequence", "payload_bytes"])
    mqtt_sub = load_csv_safe("mqtt_sub_log.csv", [
        "receive_ts", "sent_ts", "e2e_delay_s", "message_id", "sequence", "payload_bytes", "valid"
    ])
    coap_post = load_csv_safe("coap_post_log.csv", ["sent_ts", "message_id", "sequence", "payload_bytes", "response_code"])
    coap_get = load_csv_safe("coap_get_log.csv", [
        "receive_ts", "sent_ts", "e2e_delay_s", "message_id", "sequence", "payload_bytes", "response_code"
    ])
    conv_m2c = load_csv_safe("conversion_m2c_log.csv", [
        "receive_ts", "convert_start_ts", "convert_end_ts",
        "conversion_delay_s", "message_id", "valid", "action", "coap_status"
    ])
    conv_c2m = load_csv_safe("conversion_c2m_log.csv", [
        "poll_ts", "get_status", "message_id", "action",
        "publish_ts", "conversion_delay_s", "mqtt_status"
    ])
    res_log = load_csv_safe("conversion_resource_log.csv", ["timestamp", "cpu_percent", "memory_mb"])
    load_csv_safe("coap_server_log.csv", [
        "server_ts", "resource", "method", "message_id", "sent_ts", "payload_bytes", "response_code"
    ])

    if not res_log.empty:
        res_log["timestamp"] = pd.to_numeric(res_log["timestamp"], errors="coerce")

    records = []

    for _, run in runs_df.iterrows():
        run_id = str(run["run_id"])
        scenario = str(run["scenario"])
        direction = str(run["direction"])
        step = int(run["step"])
        prefix = str(run["prefix"]) + "-"
        start_ts = float(run["start_ts"])
        end_ts = float(run["end_ts"])

        # 1. Hitung pesan dikirim, diterima, delay E2E, dan delay konversi
        if direction == "M2C":
            sent_df = mqtt_pub[mqtt_pub["message_id"].astype(str).str.startswith(prefix)] if not mqtt_pub.empty else pd.DataFrame()
            recv_df = coap_get[coap_get["message_id"].astype(str).str.startswith(prefix)] if not coap_get.empty else pd.DataFrame()
            conv_df = conv_m2c[
                (conv_m2c["message_id"].astype(str).str.startswith(prefix)) &
                (conv_m2c["action"] == "forwarded")
            ] if not conv_m2c.empty else pd.DataFrame()
        else:
            sent_df = coap_post[coap_post["message_id"].astype(str).str.startswith(prefix)] if not coap_post.empty else pd.DataFrame()
            recv_df = mqtt_sub[mqtt_sub["message_id"].astype(str).str.startswith(prefix)] if not mqtt_sub.empty else pd.DataFrame()
            conv_df = conv_c2m[
                (conv_c2m["message_id"].astype(str).str.startswith(prefix)) &
                (conv_c2m["action"] == "publish")
            ] if not conv_c2m.empty else pd.DataFrame()

        sent_ids = set(sent_df["message_id"].astype(str)) if not sent_df.empty else set()
        recv_ids = set(recv_df["message_id"].astype(str)) if not recv_df.empty else set()
        matched_ids = sent_ids.intersection(recv_ids)

        n_sent = len(sent_ids)
        n_recv = len(matched_ids)
        n_lost = n_sent - n_recv

        success_pct = (n_recv / n_sent * 100.0) if n_sent > 0 else 0.0
        loss_pct = (n_lost / n_sent * 100.0) if n_sent > 0 else 0.0

        avg_e2e = pd.to_numeric(recv_df["e2e_delay_s"], errors="coerce").mean() if not recv_df.empty else 0.0
        avg_conv = pd.to_numeric(conv_df["conversion_delay_s"], errors="coerce").mean() if not conv_df.empty else 0.0

        # 2. Hitung CPU & Memori (rerata, puncak, persentil ke-95) dalam rentang waktu run
        if not res_log.empty:
            res_slice = res_log[(res_log["timestamp"] >= start_ts) & (res_log["timestamp"] <= end_ts)]
        else:
            res_slice = pd.DataFrame()

        if not res_slice.empty:
            cpu_series = pd.to_numeric(res_slice["cpu_percent"], errors="coerce").dropna()
            mem_series = pd.to_numeric(res_slice["memory_mb"], errors="coerce").dropna()
            cpu_mean = cpu_series.mean()
            cpu_max = cpu_series.max()
            cpu_p95 = cpu_series.quantile(0.95)
            mem_mean = mem_series.mean()
            mem_max = mem_series.max()
            mem_p95 = mem_series.quantile(0.95)
        else:
            cpu_mean = cpu_max = cpu_p95 = 0.0
            mem_mean = mem_max = mem_p95 = 0.0

        records.append({
            "run_id": run_id,
            "scenario": scenario,
            "direction": direction,
            "step": step,
            "rate_per_sec": float(run["rate_per_sec"]),
            "payload_bytes": int(run["payload_bytes"]),
            "n_sent": n_sent,
            "n_received": n_recv,
            "n_lost": n_lost,
            "success_rate_pct": round(success_pct, 4),
            "conversion_loss_pct": round(loss_pct, 4),
            "avg_e2e_delay_s": round(0.0 if pd.isna(avg_e2e) else avg_e2e, 6),
            "avg_conv_delay_s": round(0.0 if pd.isna(avg_conv) else avg_conv, 6),
            "cpu_mean_pct": round(cpu_mean, 2),
            "cpu_max_pct": round(cpu_max, 2),
            "cpu_p95_pct": round(cpu_p95, 2),
            "mem_mean_mb": round(mem_mean, 2),
            "mem_max_mb": round(mem_max, 2),
            "mem_p95_mb": round(mem_p95, 2),
        })

    summary_df = pd.DataFrame(records)
    summary_all_path = os.path.join(RESULT_DIR, "summary_all_runs.csv")
    summary_df.to_csv(summary_all_path, index=False)
    print(f"[OK] Ringkasan seluruh skenario disimpan di: {summary_all_path}")

    # ==========================================================
    # BAGIAN A: RINGKASAN & GRAFIK MATRIKS 10 MENIT (R1 & R2)
    # ==========================================================
    matrix_df = summary_df[summary_df["scenario"].isin(["R1", "R2"])].copy()
    if not matrix_df.empty:
        agg_10m = matrix_df.groupby(["scenario", "direction"], as_index=False).agg(
            total_dikirim=("n_sent", "sum"),
            total_diterima=("n_received", "sum"),
            rerata_keberhasilan_pct=("success_rate_pct", "mean"),
            rerata_loss_pct=("conversion_loss_pct", "mean"),
            rerata_e2e_delay_s=("avg_e2e_delay_s", "mean"),
            rerata_conv_delay_s=("avg_conv_delay_s", "mean"),
            cpu_rerata_pct=("cpu_mean_pct", "mean"),
            cpu_puncak_pct=("cpu_max_pct", "max"),
            cpu_p95_pct=("cpu_p95_pct", "mean"),
            mem_rerata_mb=("mem_mean_mb", "mean"),
            mem_puncak_mb=("mem_max_mb", "max"),
            mem_p95_mb=("mem_p95_mb", "mean"),
        ).round(4)

        agg_path = os.path.join(RESULT_DIR, "summary_matrix_10min.csv")
        agg_10m.to_csv(agg_path, index=False)
        print(f"[OK] Tabel ringkasan 10 menit disimpan di: {agg_path}\n")
        print("=== TABEL RINGKASAN PENGUJIAN 10 MENIT (R1 & R2) ===")
        print(agg_10m.to_string(index=False))
        print()

        r1 = matrix_df[matrix_df["scenario"] == "R1"].sort_values("step")
        r2 = matrix_df[matrix_df["scenario"] == "R2"].sort_values("step")

        def make_line_chart(col_y, title, ylabel, filename):
            plt.figure(figsize=(9, 5))
            if not r1.empty:
                plt.plot(r1["step"], r1[col_y], marker="o", linewidth=2, label="R1: MQTT ke CoAP")
            if not r2.empty:
                plt.plot(r2["step"], r2[col_y], marker="s", linewidth=2, label="R2: CoAP ke MQTT")
            plt.title(title, fontsize=12, fontweight="bold")
            plt.xlabel("Pengulangan / Menit ke- (Paket meningkat 10x per menit)", fontsize=10)
            plt.ylabel(ylabel, fontsize=10)
            plt.xticks(range(1, 11))
            plt.grid(True, linestyle="--", alpha=0.6)
            plt.legend()
            plt.tight_layout()
            out_path = os.path.join(RESULT_DIR, filename)
            plt.savefig(out_path, dpi=300)
            plt.close()
            print(f"[OK] Grafik disimpan di: {out_path}")

        make_line_chart(
            "avg_e2e_delay_s",
            "Rerata Delay Ujung ke Ujung per Pengulangan (10 Menit)",
            "Delay Ujung ke Ujung (detik)",
            "grafik_delay_e2e.png"
        )
        make_line_chart(
            "avg_conv_delay_s",
            "Rerata Delay Konversi pada Conversion Server (10 Menit)",
            "Delay Konversi (detik)",
            "grafik_delay_konversi.png"
        )
        make_line_chart(
            "cpu_mean_pct",
            "Rerata Penggunaan CPU Conversion Server per Pengulangan (10 Menit)",
            "Penggunaan CPU (%)",
            "grafik_cpu_conversion.png"
        )
        make_line_chart(
            "conversion_loss_pct",
            "Persentase Conversion Loss per Pengulangan (10 Menit)",
            "Conversion Loss (%)",
            "grafik_conversion_loss.png"
        )

    # ==========================================================
    # BAGIAN B: PERBANDINGAN DENGAN ARTIKEL SUMADI ET AL. (2021)
    # ==========================================================
    art_df = summary_df[summary_df["scenario"] == "article"].copy()
    if not art_df.empty:
        ref_data = pd.DataFrame([
            {"direction": "M2C", "rate_target": 10, "artikel_delay_s": 52.43407, "artikel_rtt_s": 52.9, "artikel_loss_pct": 0.0},
            {"direction": "M2C", "rate_target": 20, "artikel_delay_s": 53.11167, "artikel_rtt_s": 53.5, "artikel_loss_pct": 0.0},
            {"direction": "C2M", "rate_target": 10, "artikel_delay_s": 0.179852, "artikel_rtt_s": 0.1,  "artikel_loss_pct": 92.53731},
            {"direction": "C2M", "rate_target": 20, "artikel_delay_s": 0.182637, "artikel_rtt_s": 0.1,  "artikel_loss_pct": 95.52239},
        ])
        art_df["rate_target"] = art_df["rate_per_sec"].round().astype(int)
        comp_df = pd.merge(
            ref_data,
            art_df[["direction", "rate_target", "avg_conv_delay_s", "avg_e2e_delay_s", "conversion_loss_pct", "cpu_mean_pct"]],
            on=["direction", "rate_target"],
            how="left"
        )
        comp_path = os.path.join(RESULT_DIR, "summary_article_comparison.csv")
        comp_df.to_csv(comp_path, index=False)
        print(f"\n[OK] Tabel perbandingan dengan artikel disimpan di: {comp_path}\n")
        print("=== PERBANDINGAN HASIL REPLIKASI VS ARTIKEL SUMADI ET AL. (2021) ===")
        print(comp_df.to_string(index=False))


if __name__ == "__main__":
    analyze()