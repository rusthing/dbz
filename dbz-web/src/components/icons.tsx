/** 旧图标名到统一 lucide 图标的本地映射，避免继续依赖第二套图标库。 */
import {
  Crosshair, AlertTriangle, Building2, Check, CheckCircle2, X, Server, Layers3,
  Copy, Database, Trash2, ChevronDown, Download, Pencil, Maximize2, Upload,
  Filter, History, Import, Info, LogOut, Minus, Plus, User, Redo2, RefreshCw,
  Save, Search, Zap, Undo2, ChevronUp, ArrowUpFromLine,
} from "lucide-react";
import type { ComponentType } from "react";

type IconProps = { size?: number | string; className?: string; style?: React.CSSProperties; onClick?: () => void };
function icon(Icon: ComponentType<{ size?: number | string; className?: string; style?: React.CSSProperties }>) {
  return function DbzIcon({ size = 14, ...props }: IconProps) {
    return <Icon size={size} {...props} />;
  };
}

export const AimOutlined = icon(Crosshair);
export const AlertOutlined = icon(AlertTriangle);
export const ApartmentOutlined = icon(Building2);
export const CheckCircleOutlined = icon(CheckCircle2);
export const CheckOutlined = icon(Check);
export const CloseOutlined = icon(X);
export const CloudServerOutlined = icon(Server);
export const ClusterOutlined = icon(Layers3);
export const CopyOutlined = icon(Copy);
export const DatabaseOutlined = icon(Database);
export const DeleteOutlined = icon(Trash2);
export const DownOutlined = icon(ChevronDown);
export const DownloadOutlined = icon(Download);
export const EditOutlined = icon(Pencil);
export const ExpandOutlined = icon(Maximize2);
export const ExportOutlined = icon(ArrowUpFromLine);
export const FilterOutlined = icon(Filter);
export const HistoryOutlined = icon(History);
export const ImportOutlined = icon(Import);
export const InfoCircleOutlined = icon(Info);
export const LogoutOutlined = icon(LogOut);
export const MinusOutlined = icon(Minus);
export const PlusOutlined = icon(Plus);
export const ProfileOutlined = icon(Server);
export const RedoOutlined = icon(Redo2);
export const ReloadOutlined = icon(RefreshCw);
export const SaveOutlined = icon(Save);
export const SearchOutlined = icon(Search);
export const SyncOutlined = icon(RefreshCw);
export const ThunderboltOutlined = icon(Zap);
export const UndoOutlined = icon(Undo2);
export const UpOutlined = icon(ChevronUp);
export const UploadOutlined = icon(Upload);
export const UserOutlined = icon(User);
export const WarningOutlined = icon(AlertTriangle);
